# -*- coding: UTF-8 -*-
import logging
from datetime import datetime
import json

import app
import requests
from celery import Celery
from flask import current_app
from app.task.telephone import telephone_call_get, telephone_call_post
from app.task.task import traversal, write_alerts_to_influxdb, output_alerts_to_Dingtalk, check_key_interval, \
    get_gateway_task

from datetime import datetime as dt
from datetime import timezone, datetime, timedelta

celery_app = Celery(__name__)
logger = logging.getLogger(__name__)


@celery_app.task
def flask_app_context():
    """
    celery使用Flask上下文
    :return:
    """
    with current_app.app_context():
        return str(current_app.config)


@celery_app.task(name="tasks.exec_tree")
def diagnosis_task(data, root, values, report_values, _influxdb, _client, _redis, app, gateway_url, gateway_auth):
    if root == 'version':
        return
    eval_res = traversal(data[root], values)
    if eval_res is None or eval_res == 'None':
        return

    logger.info("listened events: '{}'".format(eval_res))

    # 30s check for duplicate reports
    if not check_key_interval(values['satelliteCode'] + eval_res, _redis, 30 * 1):
        logger.info('Already reported within 1 min: {}'.format(eval_res))
        return

    report_value = report_values[eval_res].replace("'", '"')
    report_value = json.loads(report_value)

    # Determine the value of 'end' based on the 'field' for the satellite
    if report_value['field'] == 'TMK472':
        end_field_key = 'TMK473'
    elif report_value['field'] == 'TMK2311':
        end_field_key = 'TMK2314'
    elif report_value['field'] == 'TMK2012':
        end_field_key = 'TMK2013'
    else:
        end_field_key = None  # Handle cases where there is no matching end key

    # Ensure there is an end field available
    if end_field_key is None or end_field_key not in values:
        logger.error(f"No end field key found for {report_value['field']} in satellite {values['satelliteCode']}")
        return

    # Directly use the original timestamp values in milliseconds, removing the fractional part
    start_time = int(values[report_value['field']] * 1000)  # Already in milliseconds
    end_time = int(values[end_field_key] * 1000)  # Already in milliseconds

    # Adjust start_time and end_time based on satelliteCode
    satellite_code = values['satelliteCode']

    if satellite_code == "GS-2":
        start_time_adjusted = start_time - (2 * 3600 * 1000 + 10 * 60 * 1000)  # Subtract 2 hours and 10 minutes
        end_time_adjusted = end_time + (15 * 60 * 1000)  # Add 15 minutes
    elif satellite_code in {"GS-2AP01", "GS-2AP02", "GS-2AP03", "GS-2BP01"}:
        start_time_adjusted = start_time - (30 * 60 * 1000)  # Subtract 30 minutes
        end_time_adjusted = end_time + (1 * 60 * 1000)  # Add 1 minute
    else:
        # Default case for other satellite codes (same as original logic)
        start_time_adjusted = start_time - (3600 * 1000)  # Subtract 1 hour
        end_time_adjusted = end_time + (10 * 60 * 1000)  # Add 10 minutes

    # Map satelliteCode to spacecraftID
    satellite_to_spacecraft_id = {
        "GS-1a": "1",
        "GS-2": "2",
        "GS-2AP01": "3",
        "GS-2AP02": "4",
        "GS-2AP03": "5",
        "GS-2BP01": "6",
        "GS-2BP02": "7",
        "AS02": "12",
        "AS03": "13",
        "GS-NY01": "14"
    }
    spacecraft_id = satellite_to_spacecraft_id.get(satellite_code)
    if not spacecraft_id:
        logger.error(f"Unknown satelliteCode: {satellite_code}")
        return

    # Get communication tasks and check for conflicts using the adjusted start and end times
    response = get_gateway_task(
        gateway_url,
        gateway_auth,
        start_time_adjusted,
        end_time_adjusted,
        spacecraft_id
    )

    # Extract the response data
    response_data = response.json().get('data', [])
    conflict_detected = len(response_data) > 0  # Conflict detected if the list is not empty

    # Write the alerts and send to Dingtalk, passing conflict_detected flag and response data
    write_alerts_to_influxdb(_influxdb, _client, report_value, values)
    output_alerts_to_Dingtalk(report_value, values, app.config['DINGTALK_HOST'], app.config['DINGTALK_SECRET'],
                              conflict_detected, response_data)