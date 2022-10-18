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
    check_alert_interval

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
def diagnosis_task(data, root, values, report_values, _influxdb, _client, _redis, timestamp, app, contact_data):
    if root == 'version':
        return
    eval_res = traversal(data[root], values)
    if eval_res is None or eval_res == 'None':
        return
    logger.info("listened events: '{}'".format(eval_res))

    # 40s 内曾经有不同时间戳源数据的异常报警
    # if not check_alert_interval(eval_res, _redis, 40, timestamp):
    # logger.info('No report within 20 second: {}'.format(eval_res))
    # return

    # 60*20s = 1200s, 20 mins 内曾经有过这个记录
    if not check_key_interval(values['satelliteCode'] + eval_res, _redis, 60 * 20):
        logger.info('Already reported within 20 min: {}'.format(eval_res))
        return

    if eval_res.split('-')[-1] == 'FATAL':
        telephone_call_post(app.config['TELEPHONE_HOST'], {'satelliteCode': values['satelliteCode']})

    report_value = report_values[eval_res].replace("'", '"')
    report_value = json.loads(report_value)

    # output to influxdb
    write_alerts_to_influxdb(_influxdb, _client, report_value, values)
    # output to Dingtalk
    output_alerts_to_Dingtalk(report_value, values, app.config['DINGTALK_HOST'], app.config['DINGTALK_SECRET'],
                              contact_data)


@celery_app.task(name="task.send_info")
def send_start_info(_redis):
    # 至少间隔半小时
    if not check_key_interval('last_transport_time', _redis, 60 * 30):
        return

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    logger.info("send start info at '{}'".format(now_str))

    url = "http://192.168.50.49:10000/threshold"
    headers = {"Content-Type": "application/json"}
    data = dict(id='遥测来了！',
                message='',
                time=now_str,
                level='INFO',
                details="{\"Name\":\"TT&CA\"}")
    json_body = json.dumps(data, ensure_ascii=False).encode('utf-8')
    try:

        resp = requests.post(url, headers=headers, data=json_body, timeout=10)
    except BaseException as e:
        logger.error("send start info failed: '{}'".format(e))
        resp = e
    return resp
