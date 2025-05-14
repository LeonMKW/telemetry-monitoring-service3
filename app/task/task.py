# -*- coding: UTF-8 -*-
import logging
from flask import Flask

import requests
import yaml
import json
from datetime import datetime as dt
from datetime import timezone, datetime, timedelta
from dateutil import parser
from app.utils.db import Influxdb, Redis
from app.utils.feature import feature_filter

import hmac
import hashlib
import base64
import urllib.parse
import pytz
from time import time
from requests import post

logger = logging.getLogger(__name__)


def get_header_token(post_token_url, post_token_user_name, post_token_password):
    payload = {
        "username": post_token_user_name,
        "password": post_token_password,
        "loginType": 2
    }
    response = requests.post(post_token_url, json=payload)
    response_data = response.json()

    token = response_data.get('data', {}).get('token')
    return token


def get_gateway_task(post_token_url,
                     post_token_user_name,
                     post_token_password, app_url, start, end, satelliteCodes):
    # print(f"gatewayStart: {start}, End: {end}")

    satIDs = satelliteCodes.split(",")

    # No need to convert start and end to datetime objects; they are already in milliseconds
    ts1 = int(start)  # Start time in milliseconds
    ts2 = int(end)  # End time in milliseconds

    token = get_header_token(post_token_url,
                             post_token_user_name,
                             post_token_password)

    # Define the headers with the required token
    headers = {
        'x-web-token': token
    }
    payload = {
        "startAt": ts1,
        "endAt": ts2,
        "spacecraftIds": satIDs,
        "antennaIDs": [],
        "taskType": ["COMMUNICATION"]
    }

    response = post(app_url, headers=headers, json=payload)
    return response


def load_influxdb_features(_influxdb, client, docs):
    global feature_limit
    feature_value_list = list()
    for data in docs:
        # print(data['satelliteCode'], type(data['satelliteCode']))
        satellite_list = data['satelliteCode']
        for satelliteCode in satellite_list:
            feature_values = dict()
            feature_timestamp = dict()
            feature_values['satelliteCode'] = satelliteCode
            feature_values['rule_version'] = data['rule_version']
            filters = 'where _satelliteCode = \'' + satelliteCode + '\' and time >= now() - 30s and time <= now()'
            for db_item in data:
                if db_item in ('satelliteCode', 'rule_version'):
                    continue
                for measurement in data[db_item].keys():
                    feature_limit = 1
                    for apid in data[db_item][measurement]:
                        fields = data[db_item][measurement][apid]
                        points = _influxdb.get_last(client, measurement, fields, filters, limit=feature_limit)
                        # feature_values.update(feature_filter(points))

                        if len(points) == 0:
                            continue
                        points = points[0]
                        timestamp = points.pop('time')
                        for item in points:
                            feature_timestamp[item] = timestamp
                        feature_values.update(points)

            feature_value_list.append((feature_values, feature_timestamp))
    return feature_value_list


def load_report_data(_redis):
    """
    monitoring_id:
    measurement:
    measurement_name:
    field:
    field_name:
    message:
    """
    report_data = _redis.hgetall("monitor_report_values")
    return report_data


def traversal(nodes, values):
    if type(nodes) == str:
        return nodes
    for item in nodes:
        try:
            res = eval(item, values)
        except BaseException as e:
            # logger.error("traversal eval error: '{}'".format(e))
            return None
        result = traversal(nodes[item][res], values)
        return result


def write_alerts_to_influxdb(_influxdb, _client, report_value, values):
    tag_keys = {
        'monitoringID': report_value['monitoring_id'],
        'fieldName': report_value['field'],
        'subsystemTag': report_value['measurement_name']
    }

    field_keys = {
        'subsystem': report_value['measurement_name'],
        'monitorName': report_value['field'],
        'note': report_value['message'],
        'value': values[report_value['field']],
        'satelliteCode': values['satelliteCode']
    }

    # Add conditional logic for end field
    if report_value['field'] == 'TMK472':
        end_key = 'TMK473'
    elif report_value['field'] == 'TMK2311':
        end_key = 'TMK2314'
    elif report_value['field'] == 'TMK2012':
        end_key = 'TMK2013'
    else:
        end_key = None  # For new fields like TMKR026

    if end_key and end_key in values:
        report_value['end'] = end_key
        field_keys['end'] = end_key
        field_keys['end_value'] = values[end_key]

    json_body = [{
        "measurement": "monitors",
        "time": dt.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "tags": tag_keys,
        "fields": field_keys
    }]

    try:
        resp = _influxdb.write(_client, json_body)
        logger.info(f"start writing events to influx: '{report_value['monitoring_id']}'")
    except BaseException as e:
        logger.error(f"failed to write to influx: '{report_value['monitoring_id']}', '{e}'")
        resp = e

    return resp


'''
钉钉机器人数字签名计算
'''


def get_digest(dingtalk_secret):
    # 取毫秒级别时间戳，round(x, n) 取x小数点后n位的结果，默认取整
    timestamp = str(round(time() * 1000))
    secret = dingtalk_secret
    secret_enc = secret.encode('utf-8')  # utf-8编码
    string_to_sign = '{}\n{}'.format(timestamp, secret)  # 字符串格式化拼接
    string_to_sign_enc = string_to_sign.encode('utf-8')  # utf-8编码
    hmac_code = hmac.new(secret_enc, string_to_sign_enc, digestmod=hashlib.sha256).digest()  # HmacSHA256算法计算签名
    sign = urllib.parse.quote_plus(base64.b64encode(hmac_code))  # Base64编码后进行urlEncode
    #  返回时间戳和计算好的编码拼接字符串，后面直接拼接到Webhook即可
    return f"&timestamp={timestamp}&sign={sign}"


def output_alerts_to_Dingtalk(report_value, values, dingtalk_host, dingtalk_secret, conflict_detected, response_data,
                              extra_message=""):
    url = dingtalk_host
    field_keys = dict()
    field_keys['satelliteCode'] = values['satelliteCode']
    start_field_key = report_value['field']
    end_field_key = report_value.get('end')  # Use .get to avoid KeyError

    parts = report_value['monitoring_id'].split('-', 1)
    direction = parts[1] if len(parts) > 1 else ''
    if direction:
        direction = direction.replace("推力方向", "推力方向 : ")

    if 'LZ04' in values.get('satelliteCode', '') and '已消失' in report_value['monitoring_id']:
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": "实时监测",
                "text": "### " + values['satelliteCode'] + "轨控序列已消失" + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }
    elif report_value['monitoring_id'] in ['当前轨控序列正常结束-TMK472', '当前轨控序列正常结束-TMK2012',
                                           '当前轨控序列已消失-TMK2311', '当前轨控序列已消失-TMK2012']:
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": "实时监测",
                "text": "### " + values['satelliteCode'] + "当前轨控序列正常结束" + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }
    elif report_value['monitoring_id'] in ['当前轨控序列异常结束-TMK472', '当前轨控序列异常结束-TMK2012']:

        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": "实时监测",
                "text": "### " + field_keys['satelliteCode'] + "当前轨控序列正常结束" + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }
    elif report_value['monitoring_id'] in ['当前轨控序列异常结束-TMK472', '当前轨控序列异常结束-TMK2012']:
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": "实时监测",
                "text": "### " + field_keys['satelliteCode'] + "当前轨控序列异常结束" + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }
    else:
        start_field_key = report_value.get('start', start_field_key)
        start_time = dt.fromtimestamp(values[start_field_key], tz=timezone.utc)
        current_time = dt.now(timezone.utc)
        gap_seconds = round((start_time - current_time).total_seconds())

        days = gap_seconds // (24 * 3600)
        hours = (gap_seconds % (24 * 3600)) // 3600
        minutes = (gap_seconds % 3600) // 60
        seconds = gap_seconds % 60
        gap = f"{days} 天 {hours} 时 {minutes} 分 {seconds} 秒"

        start_time_beijing = dt.fromtimestamp(values[start_field_key])

        if end_field_key and end_field_key in values:
            end_time_beijing = dt.fromtimestamp(values[end_field_key])
            time_gap_seconds = round((end_time_beijing - start_time_beijing).total_seconds())
            end_time_text = str(end_time_beijing)
        else:
            time_gap_seconds = "未知"
            end_time_text = "未知"

        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": field_keys['satelliteCode'] + " 新序列",
                "text": "### " + field_keys['satelliteCode'] + " 出现新的轨控序列" + "\n\n" +
                        "点火区间（北京时间）: " + "\n\n" +
                        str(start_time_beijing) + " 至 " +
                        end_time_text + "\n\n" +
                        str(direction) + "\n\n" +
                        "控制时长(s) : " + str(time_gap_seconds) + "\n\n" +
                        "距离点火倒计时: " + str(gap) + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" +
                        "请关注"
            }
        }

        if conflict_detected and response_data:
            conflict_message = "\n\n**发现与通信任务冲突:**\n"
            beam_number_map = {
                1: "波束 1", 2: "波束 2", 3: "波束 3", 4: "波束 4", 5: "波束 5",
                6: "波束 6", 7: "波束 7", 8: "波束 8", 9: "波束 9", 10: "波束 10",
                11: "波束 11", 12: "波束 12", 13: "波束 13", 14: "波束 14", 15: "波束 15",
                16: "波束 16"
            }
            flight_attitude_map = {
                'flatten': "平飞",
                'stare': "凝视"
            }

            for task in response_data:
                start_at_beijing = dt.fromtimestamp(task['startAt'] / 1000)
                end_at_beijing = dt.fromtimestamp(task['endAt'] / 1000)
                antenna_name = task['antenna']['name']
                beam_number = beam_number_map.get(task['stareBeamIndex'], "未知波束")
                flight_attitude = flight_attitude_map.get(task['flightAttitude'], "未知飞行模式")

                conflict_message += (
                        f"开始时间: {start_at_beijing}" + "\n\n" +
                        f"结束时间: {end_at_beijing}" + "\n\n" +
                        f"执行信关站: {antenna_name}" + "\n\n" +
                        f"波束: {beam_number}" + "\n\n" +
                        f"飞行模式: {flight_attitude}"
                )

            data["markdown"]["text"] += conflict_message

        if extra_message:
            data["markdown"]["text"] += f"\n\n**{extra_message}**"

    try:
        resp = requests.post(url + get_digest(dingtalk_secret), json=data, timeout=30)
        logger.info(f"start sending to Dingtalk: '{report_value['monitoring_id']}'")
    except BaseException as e:
        logger.error(f"failed sending to Dingtalk: '{report_value['monitoring_id']}', '{e}'")
        resp = e
    return resp


def send_dingtalk_notification(spacecraft_id, satellite_code, dingtalk_host, dingtalk_secret, start_time, end_time):
    """ Send a notification to DingTalk about the conflict """

    # Fetching DingTalk URL and Secret from the app configuration
    dingtalk_host = dingtalk_host
    dingtalk_secret = dingtalk_secret
    beijing_tz = pytz.timezone('Asia/Shanghai')
    utc_start_dt = datetime.utcfromtimestamp(start_time / 1000)
    start_beijing_dt = utc_start_dt.replace(tzinfo=pytz.utc).astimezone(beijing_tz)
    utc_end_dt = datetime.utcfromtimestamp(end_time / 1000)
    end_beijing_dt = utc_end_dt.replace(tzinfo=pytz.utc).astimezone(beijing_tz)

    # Prepare the message content
    message = f"监测到航天器 {satellite_code} 新申请通信任务与轨控任务冲突\n" \
              f"通信任务开始时间: {start_beijing_dt}\n通信任务结束时间: {end_beijing_dt}\n请关注"

    # Prepare payload for DingTalk API request
    payload = {
        "msgtype": "text",
        "text": {
            "content": message
        }
    }

    # Generate the signature for the request
    signature = get_digest(dingtalk_secret)

    # Send the request to DingTalk
    headers = {'Content-Type': 'application/json'}
    try:
        response = requests.post(f"{dingtalk_host}{signature}", data=json.dumps(payload), headers=headers)

        # Check the response status
        if response.status_code == 200:
            logger.info(f"Successfully sent DingTalk notification for spacecraft {spacecraft_id}")
        else:
            logger.error(f"Failed to send DingTalk notification for spacecraft {spacecraft_id}. " +
                         f"Response code: {response.status_code}, Response text: {response.text}")

    except requests.exceptions.RequestException as e:
        logger.error(f"Error sending DingTalk notification for spacecraft {spacecraft_id}: {e}")


def check_key_interval(_key, _redis, _expire):
    if _redis.exists(_key):
        return False
    _redis.set(_key, 'True')
    _redis.expire(_key, _expire)
    return True


def check_alert_interval(_key, _redis, _expire, _timestamp):
    alert_key = _key.split('-')[1]
    ts_value = _timestamp.get(alert_key, '')
    if _redis.exists(alert_key):
        if _redis.get(alert_key) == ts_value:
            return False
        else:
            _redis.set(alert_key, ts_value)
            _redis.expire(alert_key, _expire)
            return True
    _redis.set(alert_key, ts_value)
    _redis.expire(alert_key, _expire)
    return False


if __name__ == '__main__':
    # load feature test
    # config_path = '../../model/telemetry_features.yaml'
    # influxdb_input = Influxdb('', '', 'spacecraft')
    # client_input = influxdb_input.connect('192.16.8.161', '58086')
    # influxdb_output = Influxdb('', '', 'chronograf')
    # client_output = influxdb_output.connect('192.16.8.161', '58086')
    # value = load_influxdb_features(influxdb_input, client_input, config_path)

    '''
    # load report data test
    r = Redis('192.168.50.32', 6379)
    c = r.connect()
    report_data = load_report_data(c)

    # output test
    report_values = {"alert_id": "SMUAnalogAcquisition-星务_含综合电子_-TMN103-母线电流",
                     "measurement": "SMUAnalogAcquisition",
                     "measurement_name": "星务_含综合电子",
                     "message": "\"TMN013\" > 20",
                     "field": "TMN013",
                     "level": "WARNING"}

    values = {"TMN013": 18.002}
    res = output_to_wechat(report_values, values)
    print(res)
    res = write_alerts_to_influxdb(influxdb_output, client_output, report_values, value)
    '''
