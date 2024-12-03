# -*- coding: UTF-8 -*-
from __future__ import absolute_import

import logging
import sys
from os import environ

from app.utils.db import Influxdb, Redis

from app.diagnosis import diagnosis_task
from app.task.task import load_influxdb_features
from app.factory import create_app
from data.gen_data import get_report_values, get_contact_numbers
from app.task.task import send_dingtalk_notification

import os
import datetime
import yaml
import ruamel.yaml as ruayaml
import json
import logging
import requests
from apscheduler.schedulers.blocking import BlockingScheduler
from app.task.task import get_header_token

PYTHON_ENV = os.environ.get('PYTHON_ENV')
if PYTHON_ENV is None:
    print("Config input error:", PYTHON_ENV)
    sys.exit()
app = create_app(config_name=PYTHON_ENV.upper())
app.app_context().push()
# Configure logging (you can modify the level to INFO, DEBUG, etc., depending on your needs)
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def monitoring_check():
    # log time
    start = datetime.datetime.now()

    # 加载特征值
    # measure
    influxdb_input = Influxdb(app.config['INFLUXDB_USER'], app.config['INFLUXDB_PASSWD'],
                              app.config['INFLUXDB_DB_INPUT'])
    # measurecli
    client_input = influxdb_input.connect(app.config['INFLUXDB_HOST'],
                                          app.config['INFLUXDB_PORT'])
    # chronograf
    influxdb_output = Influxdb(app.config['INFLUXDB_USER'], app.config['INFLUXDB_PASSWD'],
                               app.config['INFLUXDB_DB_OUTPUT'])
    # chronografcli
    client_output = influxdb_output.connect(app.config['INFLUXDB_HOST_OUTPUT'],
                                            app.config['INFLUXDB_PORT'])

    gateway_url = app.config['APPLICATION_TASK']
    # gateway_auth = app.config['APPLICATION_AUTHORIZATION']

    # 获取HTTP POST返还结果的AUTH TOKEN
    post_token_url = app.config['POST_TOKEN_URL']
    post_token_user_name = app.config['POST_TOKEN_USERNAME']
    post_token_password = app.config['POST_TOKEN_PASSWORD']

    # load features dict from telemetry_features.yaml
    feature_path = app.config['FEATURE_PATH']
    with open(feature_path, 'r') as f:
        docs = yaml.load_all(f.read(), Loader=yaml.FullLoader)
    value_list = load_influxdb_features(influxdb_input, client_input, docs)
    if len(value_list) == 0:
        return
    # 加载报警信息
    r = Redis(app.config['REDIS_HOST'], app.config['REDIS_PORT'], app.config['REDIS_DB'])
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
            diagnosis_task(post_token_url,
                           post_token_user_name,
                           post_token_password,
                           data=rule_data,
                           root=tree,
                           values=values,
                           report_values=report_data,
                           _influxdb_output=influxdb_output,
                           _client_output=client_output,
                           _influxdb_input=influxdb_input,
                           _client_input=client_input,
                           _redis=c,
                           app=app,
                           gateway_url=gateway_url)

    time_elapse = datetime.datetime.now() - start
    logger.info('do func take time: {}'.format(time_elapse))


def g2t_job():
    start_time = datetime.datetime.now()  # Record start time
    starttimelog = int(start_time.timestamp())
    logger.info("g2t_job started")  # Add this log line to see if the job is being triggered

    try:
        # Get current time (start time in seconds)
        start_at = int(datetime.datetime.now().timestamp())
        end_at = start_at + 86400  # 2 hours later (in seconds)

        # logger.info(f"Start time: {start_at}, End time: {end_at}")

        # Define payload
        payload = {
            "startAt": start_at * 1000,  # Convert to milliseconds
            # "startAt": 1732844399000,  # Convert to milliseconds

            "endAt": end_at * 1000,  # Convert to milliseconds
            # "endAt": 1732930799000,  # Convert to milliseconds
            "spacecraftIds": ["2", "3", "4", "5", "6", "7"],
            "antennaIDs": [],
            "taskType": ["COMMUNICATION"]
        }

        gateway_url = app.config['APPLICATION_TASK']
        # gateway_auth = app.config['APPLICATION_AUTHORIZATION']

        # 获取HTTP POST返还结果的AUTH TOKEN
        post_token_url = app.config['POST_TOKEN_URL']
        post_token_user_name = app.config['POST_TOKEN_USERNAME']
        post_token_password = app.config['POST_TOKEN_PASSWORD']

        token = get_header_token(post_token_url, post_token_user_name, post_token_password)

        headers = {
            'x-web-token': token
        }
        response = requests.post(gateway_url, data=payload, headers=headers)
        # print(response.text)
        if response.status_code not in [200, 201]:
            logger.error(f"Failed to fetch gateway tasks: {response.text}")
            return

        # logger.info(f"Gateway response: {response.text}")
        gateway_tasks = response.json()

        # Set up Redis client
        r = Redis(app.config['REDIS_HOST'], app.config['REDIS_PORT'])
        c = r.connect()

        # Define spacecraft ID to measurement and satellite code mapping
        spacecraft_mapping = {
            "2": ("tm_all_v02", "GS-2"),
            "3": ("tm_all_GS2ABP", "GS-2AP01"),
            "4": ("tm_all_GS2ABP", "GS-2AP02"),
            "5": ("tm_all_GS2ABP", "GS-2AP03"),
            "6": ("tm_all_GS2ABP", "GS-2BP01"),
            "7": ("tm_all_GS2CP", "GS-2BP02"),
        }

        # Process each gateway task
        for task in gateway_tasks.get('data', {}).get('fca', []):
            # print(gateway_tasks)
            spacecraft_id = task['satellite']['id']  # spacecraftId based on your response structure
            start_time_gateway = task['startAt']
            end_time_gateway = task['endAt']
            # Adjust start_time_adj (consistent for all spacecraft IDs)
            start_time_adj = int((start_time_gateway / 1000) - 1800)  # Adjust by -30 minutes

            # Adjust end_time_adj dynamically based on spacecraft ID
            if spacecraft_id == '2':  # Check if spacecraft ID is 2
                end_time_adj = int((end_time_gateway / 1000) + (2 * 3600 + 10 * 60))  # Adjust by +2 hours 10 minutes
            else:
                end_time_adj = int((end_time_gateway / 1000) + 2400)  # Default adjust by +40 minutes

            # print(task['startAt'])
            # print(start_time_adj)
            # print(end_time_adj)
            # Get measurement and satellite code based on spacecraft_id
            if spacecraft_id in spacecraft_mapping:
                measurement, satellite_code = spacecraft_mapping[spacecraft_id]
            else:
                logger.warning(f"Unsupported spacecraft_id {spacecraft_id}, skipping task.")
                continue  # Skip unsupported spacecraft

            # Log adjustments for debugging
            # logger.info(f"Adjusted start_time_adj for spacecraft {spacecraft_id}: {start_time_adj}")
            # logger.info(f"Adjusted end_time_adj for spacecraft {spacecraft_id}: {end_time_adj}")

            # Fetch the correct InfluxDB measurements based on spacecraftId
            logger.info(
                f"Processing task for spacecraft {spacecraft_id} ({satellite_code}) with measurement {measurement}")

            # Query InfluxDB for TMK472 and TMK473
            influxdb_input = Influxdb(app.config['INFLUXDB_USER'], app.config['INFLUXDB_PASSWD'],
                                      app.config['INFLUXDB_DB_INPUT'])
            client_input = influxdb_input.connect(app.config['INFLUXDB_HOST'], app.config['INFLUXDB_PORT'])

            query = f"SELECT TMK472, TMK473, _satelliteCode FROM {measurement} " \
                    f"WHERE ((_satelliteCode = '{satellite_code}' " \
                    f"AND (TMK472 >= {start_time_adj} AND TMK472 <= {end_time_adj})) " \
                    f"OR (_satelliteCode = '{satellite_code}' " \
                    f"AND (TMK473 >= {start_time_adj} AND TMK473 <= {end_time_adj}))) " \
                    f"ORDER BY time DESC LIMIT 1"
            # print(query)
            # logger.info(f"InfluxDB query: {query}")
            result = client_input.query(query)

            if result:
                for point in result.get_points():
                    tmk472 = point.get('TMK472')
                    tmk473 = point.get('TMK473')

                    # Check if either TMK472 or TMK473 has a conflict
                    conflict_detected = False
                    if tmk472 or tmk473:
                        # logger.info(f"Found TMK472 data: {tmk472}")
                        # logger.info(f"Found TMK473 data: {tmk473}")
                        # if abs(tmk472 - start_time_gateway / 1000) < 15 * 60:  # 15 minutes conflict
                        conflict_detected = True
                    # if tmk473:
                    #
                    #     # if abs(tmk473 - start_time_gateway / 1000) < 15 * 60:  # 15 minutes conflict
                    #     conflict_detected = True

                    # If conflict is detected, handle the notification
                    if conflict_detected:
                        # Check Redis to avoid duplicate notifications
                        record_key = f"{spacecraft_id}_{satellite_code}_{start_time_gateway}_{end_time_gateway}"
                        if not c.exists(record_key):
                            # Send DingTalk notification about conflict
                            send_dingtalk_notification(spacecraft_id, satellite_code,
                                                       app.config['DINGTALK_HOST'],
                                                       app.config['DINGTALK_SECRET'],
                                                       start_time_gateway, end_time_gateway)

                            # Write record to Redis to avoid future duplicates
                            c.set(record_key, '1', ex=86400)  # Store for 1 day
                            logger.info(f"航天器 {spacecraft_id}通信与轨控任务冲突,请关注.")
                        else:
                            logger.info(f"Conflict for spacecraft {spacecraft_id} already notified.")
                    else:
                        logger.warning(f"No conflict found for {satellite_code} at {start_time_gateway}")
            else:
                logger.warning(f"No InfluxDB data found for {satellite_code} at {start_time_gateway}")
    except Exception as e:
        logger.error(f"Error in g2t_job: {e}")

    end_time = datetime.datetime.now()  # Record end time
    endtimelog = int(end_time.timestamp())
    execution_time = endtimelog - starttimelog  # Calculate execution time
    logger.info(f"g2t_job execution took {execution_time:.4f} seconds")  # Log the execution time
    # logger.info(f"g2t_job execution completed")  # Completion log


def start_service():
    scheduler = BlockingScheduler()

    # Add the jobs
    scheduler.add_job(monitoring_check, 'interval', seconds=15, max_instances=10, id='test_job1')
    logger.info("Scheduled 'monitoring_check' job.")

    scheduler.add_job(g2t_job, 'interval', seconds=15, max_instances=20, id='g2t_job')
    logger.info("Scheduled 'g2t_job' job.")

    # Start the scheduler
    logger.info("Starting scheduler...")
    scheduler.start()


@app.route("/")
def hello_world():
    return 'hello world'


if __name__ == "__main__":
    port = int(environ.get("PORT", 7878))
    app.run(host='0.0.0.0', port=port, debug=True)
