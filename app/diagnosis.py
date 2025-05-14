# -*- coding: UTF-8 -*-
import logging
from datetime import datetime
import json

import app
import requests
from flask import current_app
from app.task.task import traversal, write_alerts_to_influxdb, output_alerts_to_Dingtalk, check_key_interval, \
    get_gateway_task

logger = logging.getLogger(__name__)


def flask_app_context():
    """
    celery使用Flask上下文
    :return:
    """
    with current_app.app_context():
        return str(current_app.config)


def diagnosis_task(post_token_url,
                   post_token_user_name,
                   post_token_password, data, root, values, report_values, _influxdb_output, _client_output,
                   _influxdb_input, _client_input, _redis, app, gateway_url):
    if root == 'version':
        return
    eval_res = traversal(data[root], values)
    if eval_res is None or eval_res == 'None':
        return

    logger.info("listened events: '{}'".format(eval_res))

    if not check_key_interval(values['satelliteCode'] + eval_res, _redis, 30 * 1):
        logger.info('Already reported within 1 min: {}'.format(eval_res))
        return

    report_value = report_values[eval_res].replace("'", '"')
    report_value = json.loads(report_value)
    # print("report_values1111",report_values)
    # print("report_value",report_value)
    # print("values",values)
    satellite_code = values['satelliteCode']

    satellite_to_spacecraft_id = {
        "GS-1a": "1",
        "GS-2": "2",
        "GS-2AP01": "3",
        "GS-2AP02": "4",
        "GS-2AP03": "5",
        "GS-2BP01": "6",
        "GS-2BP02": "7",
        "AS02": "12",
        "GS-NY01": "14",
        "LZ04": "30"
    }

    spacecraft_id = satellite_to_spacecraft_id.get(satellite_code)
    if not spacecraft_id:
        logger.error(f"Unknown satelliteCode: {satellite_code}")
        return

    if satellite_code == "LZ04":
        base_time = values.get(report_value['field'])
        if base_time is None:
            logger.error(f"Missing telemetry value for field: {report_value['field']} in satellite {satellite_code}")
            return
        conflict_detected = False
        response_data = []

        report_value['start'] = 'synthetic_start'
        values['synthetic_start'] = base_time + 1200  # in seconds

        # Inject synthetic 'end' values for output_alerts_to_Dingtalk
        report_value['end'] = 'synthetic_end'
        values['synthetic_end'] = base_time + 3900  # end time in seconds

    else:
        if report_value['field'] == 'TMK472':
            end_field_key = 'TMK473'
        elif report_value['field'] == 'TMK2311':
            end_field_key = 'TMK2314'
        elif report_value['field'] == 'TMK2012':
            end_field_key = 'TMK2013'
        else:
            end_field_key = None

        if end_field_key is None or end_field_key not in values:
            logger.error(f"No end field key found for {report_value['field']} in satellite {satellite_code}")
            return

        start_time = int(values[report_value['field']] * 1000)
        end_time = int(values[end_field_key] * 1000)

        if satellite_code == "GS-2":
            start_time_adjusted = start_time - (2 * 3600 * 1000 + 10 * 60 * 1000)
            end_time_adjusted = end_time + (15 * 60 * 1000)
        elif satellite_code in {"GS-2AP01", "GS-2AP02", "GS-2AP03", "GS-2BP01"}:
            start_time_adjusted = start_time - (40 * 60 * 1000)
            end_time_adjusted = end_time + (15 * 60 * 1000)
        else:
            start_time_adjusted = start_time - (3600 * 1000)
            end_time_adjusted = end_time + (15 * 60 * 1000)

        response = get_gateway_task(post_token_url,
                                    post_token_user_name,
                                    post_token_password, gateway_url, start_time_adjusted, end_time_adjusted, spacecraft_id)
        response_data = response.json().get('data', {}).get('fca', [])
        conflict_detected = len(response_data) > 0

    fields_primary = ["TMK2008", "TMK2036", "TMK2038"]
    fields_secondary = ["TMK2009", "TMK2037", "TMK2039"]
    last_values_primary = _influxdb_input.get_last(_client_input, "tm_all_ASvast01", fields_primary)
    last_values_secondary = _influxdb_input.get_last(_client_input, "tm_all_ASvast01", fields_secondary)

    conflict_message = ""

    if "TMK2012" in values and "TMK2013" in values:
        tmk2012 = values["TMK2012"]
        tmk2013 = values["TMK2013"]

        start_time_window = tmk2012 - 7200
        end_time_window = tmk2013 + 7200

        if last_values_primary:
            for field in fields_primary:
                field_value = last_values_primary[0].get(field)
                if field_value is not None and start_time_window <= field_value <= end_time_window:
                    conflict_message = "发现AS02轨控与成像任务冲突"
                    break

        if not conflict_message and last_values_secondary:
            for field in fields_secondary:
                field_value = last_values_secondary[0].get(field)
                if field_value is not None and start_time_window <= field_value <= end_time_window:
                    conflict_message = "发现AS02轨控与成像任务冲突"
                    break

    write_alerts_to_influxdb(_influxdb_output, _client_output, report_value, values)
    output_alerts_to_Dingtalk(
        report_value, values, app.config['DINGTALK_HOST'], app.config['DINGTALK_SECRET'],
        conflict_detected, response_data, extra_message=conflict_message
    )


# def diagnosis_task(post_token_url,
#                    post_token_user_name,
#                    post_token_password, data, root, values, report_values, _influxdb_output, _client_output,
#                    _influxdb_input, _client_input, _redis, app, gateway_url):
#     if root == 'version':
#         return
#     eval_res = traversal(data[root], values)
#     if eval_res is None or eval_res == 'None':
#         return
#
#     logger.info("listened events: '{}'".format(eval_res))
#
#     # 30s check for duplicate reports
#     if not check_key_interval(values['satelliteCode'] + eval_res, _redis, 30 * 1):
#         logger.info('Already reported within 1 min: {}'.format(eval_res))
#         return
#
#     report_value = report_values[eval_res].replace("'", '"')
#     report_value = json.loads(report_value)
#
#     # Determine the value of 'end' based on the 'field' for the satellite
#     if report_value['field'] == 'TMK472':
#         end_field_key = 'TMK473'
#     elif report_value['field'] == 'TMK2311':
#         end_field_key = 'TMK2314'
#     elif report_value['field'] == 'TMK2012':
#         end_field_key = 'TMK2013'
#     else:
#         end_field_key = None  # Handle cases where there is no matching end key
#
#     # Ensure there is an end field available
#     if end_field_key is None or end_field_key not in values:
#         logger.error(f"No end field key found for {report_value['field']} in satellite {values['satelliteCode']}")
#         return
#
#     # Directly use the original timestamp values in milliseconds, removing the fractional part
#     start_time = int(values[report_value['field']] * 1000)  # Already in milliseconds
#     end_time = int(values[end_field_key] * 1000)  # Already in milliseconds
#
#     # Adjust start_time and end_time based on satelliteCode
#     satellite_code = values['satelliteCode']
#
#     if satellite_code == "GS-2":
#         start_time_adjusted = start_time - (2 * 3600 * 1000 + 10 * 60 * 1000)  # Subtract 2 hours and 10 minutes
#         end_time_adjusted = end_time + (15 * 60 * 1000)  # Add 15 minutes
#     elif satellite_code in {"GS-2AP01", "GS-2AP02", "GS-2AP03", "GS-2BP01"}:
#         start_time_adjusted = start_time - (40 * 60 * 1000)  # Subtract 40 minutes
#         end_time_adjusted = end_time + (15 * 60 * 1000)  # Add 15 minutes
#     else:
#         start_time_adjusted = start_time - (3600 * 1000)  # Subtract 1 hour
#         end_time_adjusted = end_time + (15 * 60 * 1000)  # Add 15 minutes
#
#     satellite_to_spacecraft_id = {
#         "GS-1a": "1",
#         "GS-2": "2",
#         "GS-2AP01": "3",
#         "GS-2AP02": "4",
#         "GS-2AP03": "5",
#         "GS-2BP01": "6",
#         "GS-2BP02": "7",
#         "AS02": "12",
#         "GS-NY01": "14"
#     }
#     spacecraft_id = satellite_to_spacecraft_id.get(satellite_code)
#     if not spacecraft_id:
#         logger.error(f"Unknown satelliteCode: {satellite_code}")
#         return
#
#     response = get_gateway_task(post_token_url,
#                                 post_token_user_name,
#                                 post_token_password, gateway_url, start_time_adjusted, end_time_adjusted, spacecraft_id)
#
#     response_data = response.json().get('data', {}).get('fca', [])
#     conflict_detected = len(response_data) > 0  # Conflict detected if the list is not empty
#
#     # Fetch latest telemetry data
#     fields_primary = ["TMK2008", "TMK2036", "TMK2038"]
#     fields_secondary = ["TMK2009", "TMK2037", "TMK2039"]
#     last_values_primary = _influxdb_input.get_last(_client_input, "tm_all_ASvast01", fields_primary)
#     last_values_secondary = _influxdb_input.get_last(_client_input, "tm_all_ASvast01", fields_secondary)
#
#     # Check for conflict conditions
#     conflict_message = ""
#
#     if "TMK2012" in values and "TMK2013" in values:
#         tmk2012 = values["TMK2012"]
#         tmk2013 = values["TMK2013"]
#
#         # Calculate the window: TMK2012 - 2 hours to TMK2013 + 2 hours
#         start_time_window = tmk2012 - 7200  # TMK2012 value - 2 hours
#         end_time_window = tmk2013 + 7200    # TMK2013 value + 2 hours
#
#         # Check if any of the fields fall within this time window (TMK2036, TMK2037, TMK2038, TMK2039)
#         if last_values_primary:
#             for field in fields_primary:
#                 field_value = last_values_primary[0].get(field)
#                 if field_value is not None and start_time_window <= field_value <= end_time_window:
#                     conflict_message = "发现AS02轨控与成像任务冲突"
#                     break
#
#         if not conflict_message and last_values_secondary:
#             for field in fields_secondary:
#                 field_value = last_values_secondary[0].get(field)
#                 if field_value is not None and start_time_window <= field_value <= end_time_window:
#                     conflict_message = "发现AS02轨控与成像任务冲突"
#                     break
#
#     # Write alerts to InfluxDB and send notifications
#     write_alerts_to_influxdb(_influxdb_output, _client_output, report_value, values)
#     output_alerts_to_Dingtalk(
#         report_value, values, app.config['DINGTALK_HOST'], app.config['DINGTALK_SECRET'],
#         conflict_detected, response_data, extra_message=conflict_message
#     )
