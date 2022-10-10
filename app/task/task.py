# -*- coding: UTF-8 -*-
import logging
from flask import Flask

import requests
import yaml
import json
from datetime import datetime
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
            filters = 'where _satelliteCode = \'' + satelliteCode + '\' and time >= now() - 180s and time <= now()'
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

            filters1 = 'where _satelliteCode = \'' + satelliteCode + '\' and time > now() - 60m  and time < now()'
            points1 = _influxdb.get_last(client, 'operation', ['TTC_end'], filters1, limit=feature_limit)
            if len(points1) == 0:
                pass
            else:
                points = points1[0]
                feature_values.update(points)

            #            if len(points1) == 0:
            #                continue
            #            points = points[0]
            #            feature_values.update(points)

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
    """
    tag: monitoringID (monitoring_id)
    tag: fieldName (field)
    tag: subsystemTag (measurement_name)
    tag: orbitID
    tag: satelliteID
    field: value
    field: subsystem (measurement_name)
    field: alertName (field)
    field: alertExpr (message)
    todo list - 增加多星判定
    """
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
    json_body = [
        {
            "measurement": "monitors",
            "time": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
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


def output_alerts_to_Dingtalk(report_value, values, dingtalk_host, dingtalk_secret, contact_data, phonelist=None):
    url = dingtalk_host
    field_keys = dict()
    field_keys['satelliteCode'] = values['satelliteCode']
    field_key = report_value['field']

    phonelist = [0]
    if field_keys['satelliteCode'] == 'GS-1a':
        phonelist = contact_data['all']['phone']
    else:
        if report_value['measurement_name'] == '姿轨控':
            phonelist = contact_data['姿轨控']['phone']
        elif report_value['measurement_name'] == "星务":
            phonelist = contact_data['星务']['phone']
        elif report_value['measurement_name'] == "热控":
            phonelist = contact_data['热控']['phone']
        elif report_value['measurement_name'] == "电源":
            phonelist = contact_data['电源']['phone']
        elif report_value['measurement_name'] == "姿轨控系统" or report_value['measurement_name'] == "固定区":
            phonelist = "所有人"
        else:
            phonelist = "None"

    if phonelist == "所有人":
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": field_keys['satelliteCode'] + report_value['measurement_name'] + "实时监测",
                "text": "### 监测到事件: " + report_value['monitoring_id'] + "\n\n" + "分系统: " + report_value[
                    'measurement_name'] + "  备注:" + report_value[
                            'message'] + "\n\n" + "遥测项: " + field_key + " 遥测值: " + str(
                    values[field_key]) + "\n\n" + "\n\n" + "卫星代号: " +
                        field_keys['satelliteCode'] + "\n\n" + "事件发现时间: " + datetime.now().strftime(
                    "%Y-%m-%d %H:%M:%S") + "\n\n" + "请 @所有人 关注"

            },
            "at": {
                "atMobiles": [],
                "isAtAll": True
            }
        }
    elif phonelist == "None":
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": field_keys['satelliteCode'] + report_value['measurement_name'] + "实时监测",
                "text": "### 监测到事件: " + report_value['monitoring_id'] + "\n\n" + "分系统: " + report_value[
                    'measurement_name'] + "  备注:" + report_value[
                            'message'] + "\n\n" + "遥测项: " + field_key + " 遥测值: " + str(
                    values[field_key]) + "\n\n" + "\n\n" + "卫星代号: " +
                        field_keys['satelliteCode'] + "\n\n" + "事件发现时间: " + datetime.now().strftime(
                    "%Y-%m-%d %H:%M:%S") + "\n\n" + "请关注"
            },
        }
    else:
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": field_keys['satelliteCode'] + report_value['measurement_name'] + "实时监测",
                "text": "### 监测到事件: " + report_value['monitoring_id'] + "\n\n" + "分系统: " + report_value[
                    'measurement_name'] + "  备注:" + report_value[
                            'message'] + "\n\n" + "遥测项: " + field_key + " 遥测值: " + str(
                    values[field_key]) + "\n\n" + "\n\n" + "卫星代号: " +
                        field_keys['satelliteCode'] + "\n\n" + "事件发现时间: " + datetime.now().strftime(
                    "%Y-%m-%d %H:%M:%S") + "\n\n" + "请 @" + str(phonelist) + " 关注"

            },
            "at": {
                "atMobiles": [
                    phonelist
                ]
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
