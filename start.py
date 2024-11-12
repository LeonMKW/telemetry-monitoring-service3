# -*- coding: UTF-8 -*-
from __future__ import absolute_import

import logging
import sys
from os import environ

from app.utils.db import Influxdb, Redis

from app.celery import diagnosis_task
from app.task.task import load_influxdb_features
from app.factory import create_app
from data.gen_data import get_report_values, get_contact_numbers

import os
import datetime
import yaml
import ruamel.yaml as ruayaml
from pathlib import Path
from apscheduler.schedulers.blocking import BlockingScheduler
from app.task.telephone import telephone_call_get, telephone_call_post

PYTHON_ENV = os.environ.get('PYTHON_ENV')
if PYTHON_ENV is None:
    print("Config input error:", PYTHON_ENV)
    sys.exit()
app = create_app(config_name=PYTHON_ENV.upper())
app.app_context().push()
logger = logging.getLogger(__name__)


def monitoring_check():
    # log time
    start = datetime.datetime.now()

    # 加载特征值
    #measure
    influxdb_input = Influxdb(app.config['INFLUXDB_USER'], app.config['INFLUXDB_PASSWD'],
                              app.config['INFLUXDB_DB_INPUT'])
    #measurecli
    client_input = influxdb_input.connect(app.config['INFLUXDB_HOST'],
                                          app.config['INFLUXDB_PORT'])
    #chronograf
    influxdb_output = Influxdb(app.config['INFLUXDB_USER'], app.config['INFLUXDB_PASSWD'],
                               app.config['INFLUXDB_DB_OUTPUT'])
    ##chronografcli
    client_output = influxdb_output.connect(app.config['INFLUXDB_HOST_OUTPUT'],
                                            app.config['INFLUXDB_PORT'])

    gateway_url = app.config['APPLICATION_TASK']
    gateway_auth = app.config['APPLICATION_AUTHORIZATION']

    # load features dict from telemetry_features.yaml
    feature_path = app.config['FEATURE_PATH']
    with open(feature_path, 'r') as f:
        docs = yaml.load_all(f.read(), Loader=yaml.FullLoader)
    value_list = load_influxdb_features(influxdb_input, client_input, docs)
    if len(value_list) == 0:
        return
    # 加载报警信息
    r = Redis(app.config['REDIS_HOST'], app.config['REDIS_PORT'])
    c = r.connect()
    report_data = get_report_values(app.config['REPORT_VALUES_PATH'])
    contact_data = get_contact_numbers(app.config['DINGTALK_CONTACTS'])
    # 发送遥测开始通知
    # send_start_info(c)

    # config_data = app.config['FAULT_TREE_DATA']
    # 执行规则树并处理
    config_name = app.config['FAULT_TREE_PATH']
    with open(config_name, "r", encoding="UTF-8") as f:
        rua = ruayaml.YAML()
        config_docs = rua.load_all(f.read())
    config_data = dict()
    for doc_item in config_docs:
        config_data[doc_item['version']] = doc_item

    for satellite_item in value_list:
        values = satellite_item[0]
        if len(values) <= 2:
            continue
        load_ts = satellite_item[1]
        rule_version = values['rule_version']
        rule_data = config_data[rule_version]
        for tree in rule_data:
            diagnosis_task(data=rule_data,
                           root=tree,
                           values=values,
                           report_values=report_data,
                           _influxdb_output=influxdb_output,
                           _client_output=client_output,
                           _influxdb_input=influxdb_input,
                           _client_input=client_input,
                           _redis=c,
                           app=app,
                           gateway_url=gateway_url,
                           gateway_auth=gateway_auth)

    time_elapse = datetime.datetime.now() - start
    logger.info('do func take time: {}'.format(time_elapse))


def start_service():
    scheduler = BlockingScheduler()
    scheduler.add_job(monitoring_check, 'interval', seconds=15, max_instances=10, id='test_job1')
    scheduler.start()


@app.route("/")
def hello_world():
    return 'hello world'


if __name__ == "__main__":
    port = int(environ.get("PORT", 7878))
    app.run(host='0.0.0.0', port=port, debug=True)

# telephone_call_post('http://172.16.10.51:6002/api/orbit/alert/emergency')
