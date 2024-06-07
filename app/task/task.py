# -*- coding: UTF-8 -*-
import logging
from flask import Flask

import requests
import yaml
import json
from datetime import datetime as dt
from datetime import timezone
from app.utils.db import Influxdb, Redis
from app.utils.feature import feature_filter

import hmac
import hashlib
import base64
import urllib.parse
from time import time
from functools import reduce

logger = logging.getLogger(__name__)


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
    tag_keys = dict()
    tag_keys['monitoringID'] = report_value['monitoring_id']
    tag_keys['fieldName'] = report_value['field']
    tag_keys['subsystemTag'] = report_value['measurement_name']
    field_keys = dict()
    field_keys['subsystem'] = report_value['measurement_name']
    field_keys['monitorName'] = report_value['field']
    field_keys['note'] = report_value['message']
    field_keys['value'] = values[report_value['field']]
    field_keys['satelliteCode'] = values['satelliteCode']

    # Determine the value of 'end' based on the value of report_value['field']
    if report_value['field'] == 'TMK472':
        field_keys['end'] = 'TMK473'
    elif report_value['field'] == 'TMK2311':
        field_keys['end'] = 'TMK2314'
    elif report_value['field'] == 'TMK2012':
        field_keys['end'] = 'TMK2013'

    # Set report_value['end'] based on the value of field_keys['end']
    report_value['end'] = field_keys['end']

    field_keys['end_value'] = values[report_value['end']]

    json_body = [
        {
            "measurement": "monitors",
            "time": dt.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
            "tags": tag_keys,
            "fields": field_keys
        }
    ]
    try:
        resp = _influxdb.write(_client, json_body)
        logger.info("start writing events to influx: '{}'".format(report_value['monitoring_id']))
    except BaseException as e:
        logger.error("failed to write to influx: '{}', '{}'".format(report_value['monitoring_id'], e))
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


def output_alerts_to_Dingtalk(report_value, values, dingtalk_host, dingtalk_secret):
    url = dingtalk_host
    field_keys = dict()
    field_keys['satelliteCode'] = values['satelliteCode']
    start_field_key = report_value['field']
    end_field_key = report_value['end']

    # seperate monitor info
    parts = report_value['monitoring_id'].split('-', 1)
    direction = parts[1] if len(parts) > 1 else ''
    # Add a colon after "推力方向" if the second part is not empty
    if direction:
        direction = direction.replace("推力方向", "推力方向 : ")

    if report_value['monitoring_id'] == '当前轨控序列正常结束-TMK472' or \
            report_value['monitoring_id'] == '当前轨控序列正常结束-TMK2012' or \
            report_value['monitoring_id'] == '当前轨控序列已消失-TMK2311' or \
            report_value['monitoring_id'] == '当前轨控序列已消失-TMK2012':
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": "实时监测",
                "text": "### " + field_keys['satelliteCode'] + "当前轨控序列正常结束" + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }
    elif report_value['monitoring_id'] == '当前轨控序列异常结束-TMK472' or \
            report_value['monitoring_id'] == '当前轨控序列异常结束-TMK2012':
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": "实时监测",
                "text": "### " + field_keys['satelliteCode'] + "当前轨控序列异常结束" + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }
    else:
        start_time = dt.fromtimestamp(values[start_field_key], tz=timezone.utc)
        current_time = dt.now(timezone.utc)
        gap_seconds = round((start_time - current_time).total_seconds())

        # Convert the gap in seconds into days, hours, minutes, and seconds
        days = gap_seconds // (24 * 3600)
        hours = (gap_seconds % (24 * 3600)) // 3600
        minutes = (gap_seconds % 3600) // 60
        seconds = gap_seconds % 60

        # Construct the gap string
        gap = f"{days} 天 {hours} 时 {minutes} 分 {seconds} 秒"
        # start end
        start_time_beijing = dt.fromtimestamp(values[start_field_key])
        end_time_beijing = dt.fromtimestamp(values[end_field_key])
        time_gap_seconds = round((end_time_beijing - start_time_beijing).total_seconds())

        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": field_keys['satelliteCode'] + "新序列",
                "text": "### " + field_keys['satelliteCode'] + " 出现新的轨控序列" + "\n\n" +
                        "点火区间（北京时间）: " + "\n\n" +
                        str(dt.fromtimestamp(values[start_field_key])) + " 至 " +
                        str(dt.fromtimestamp(values[end_field_key])) + "\n\n" +
                        str(direction) + "\n\n" +
                        "控制时长(s) : " + str(time_gap_seconds) + "\n\n" +
                        "距离点火倒计时: " + str(gap) + "\n\n" +
                        "事件发现时间: " + dt.now().strftime("%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            }
        }

    # print(report_value)
    # json_body = json.dumps(data, ensure_ascii=False).encode('utf-8')
    try:
        resp = requests.post(url + get_digest(dingtalk_secret), json=data, timeout=30)
        logger.info("start sending to Dingtalk: '{}'".format(report_value['monitoring_id']))
    except BaseException as e:
        logger.error("failed sending to Dingtalk: '{}', '{}'".format(report_value['monitoring_id'], e))
        resp = e
    return resp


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
