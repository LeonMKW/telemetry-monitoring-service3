# -*- coding: UTF-8 -*-
import redis
import pandas as pd


def get_report_values(csv_name):
    """
    alert_id:
    measurement:
    measurement_name:
    field:
    field_name:
    level:
    message:
    """
    df = pd.read_csv(csv_name)
    report_values = dict()
    for row in df.itertuples():
        data = dict()
        data['alert_id'] = getattr(row, 'alert_id')
        data['measurement'] = getattr(row, 'measurement')
        data['measurement_name'] = getattr(row, 'measurement_name')
        data['field'] = getattr(row, 'field')
        data['field_name'] = getattr(row, 'field_name')
        data['level'] = getattr(row, 'level')
        data['message'] = getattr(row, 'message')
        report_values[getattr(row, 'alert_id')] = str(data)
    return report_values
    # resp = _redis.hmset("report_values", report_values)
    # return resp


def get_contact_numbers(csv):
    df = pd.read_csv(csv)
    contacts = {}
    for row in df.itertuples():
        data = {'satelliteCode': getattr(row, 'satelliteCode'), 'measurement_name': getattr(row, 'measurement_name'),
                'phone': getattr(row, 'phone')}
        contacts[getattr(row, 'measurement_name')] = data
    return contacts


if __name__ == '__main__':
    csv_name = 'report_values.csv'
    r = redis.StrictRedis('127.0.0.1', 6379, decode_responses=True, charset='utf-8')

    # res = upload_report_values(r, csv_name)
    # print(res)
