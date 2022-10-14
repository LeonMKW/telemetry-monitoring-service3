#! /usr/bin/env bash

function restart {
    #pm2 start start.py --name=healthy-management  --interpreter  /usr/local/miniconda/envs/healthy-management/bin/python
    pm2 stop telemetry-monitoring-service
    pm2 delete telemetry-monitoring-service
    pm2 start start.py --name=telemetry-monitoring-service  --interpreter  /usr/local/miniconda/envs/telemetry-monitoring-service/bin/python
    pm2 save
}

function start {
  pip install -r requirements.txt -i pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple
  python start.py
}

action=${1}
$action
