# -*- coding: UTF-8 -*-
import redis
from flask import current_app
from influxdb import InfluxDBClient
from datetime import datetime


class Redis(object):
    """
    redis数据库操作
    """

    def __init__(self, _host, _port, _db=1):  # Default to DB0 if no db is provided
        self._host = _host
        self._port = _port
        self._db = _db  # Store the database to connect to

    def connect(self):
        # Connect to the specified Redis DB
        r = redis.StrictRedis(
            host=self._host,
            port=self._port,
            db=self._db,  # Use the specified database
            decode_responses=True,
            charset='utf-8'
        )
        return r

    def write(self, r, key, value, expire=None):
        """
        写入键值对
        """
        # 判断是否有过期时间，没有就设置默认值
        if expire:
            expire_in_seconds = expire
        else:
            expire_in_seconds = current_app.config['REDIS_EXPIRE']
        r.set(key, value, ex=expire_in_seconds)

    def read(self, r, key):
        """
        读取键值对内容
        """
        value = r.get(key)
        return value.decode('utf-8') if value else value

    def hset(self, r, name, key, value):
        """
        写入hash表
        """
        r.hset(name, key, value)

    def hmset(self, r, key, *value):
        """
        读取指定hash表的所有给定字段的值
        """
        value = r.hmset(key, *value)
        return value

    def hget(self, r, name, key):
        """
        读取指定hash表的键值
        """
        value = r.hget(name, key)
        return value.decode('utf-8') if value else value

    def hgetall(self, r, name):
        """
        获取指定hash表所有的值
        """
        return r.hgetall(name)

    def delete(self, r, *names):
        """
        删除一个或者多个
        """
        r.delete(*names)

    def hdel(self, r, name, key):
        """
        删除指定hash表的键值
        """
        r.hdel(name, key)

    def expire(self, r, name, expire=None):
        """
        设置过期时间
        """
        if expire:
            expire_in_seconds = expire
        else:
            expire_in_seconds = current_app.config['REDIS_EXPIRE']
        r.expire(name, expire_in_seconds)


class Influxdb(object):
    """
    influxdb数据库操作
    """

    def __init__(self, _user, _pwd, _dbname):
        self._user = _user
        self._pwd = _pwd
        self._dbname = _dbname

    def connect(self, _host, _port):
        client = InfluxDBClient(_host, _port, self._user, self._pwd, self._dbname)
        return client

    def get_last(self, _client, measurement, fields, filters=None, limit=3):
        # Set filters to an empty string if None
        filters = filters or ""
        query_str = (
                'select ' + ','.join([x for x in fields]) +
                ' from \"' + measurement + '\" ' + filters +
                ' order by time desc limit ' + str(limit)
        )
        # print(query_str)
        result = _client.query(query_str)
        if len(result) == 0:
            return {}
        points = list(result.get_points())
        return points

    def insert(self, _client, measurement, fields):
        pass

    def write(self, _client, json_body):
        """
        写入数据
        """
        i = _client.write_points(json_body)


def check_str_is_cn(str_all):
    """检查字符串中是否有中文字符"""
    for s in str_all:
        if '\u4e00' <= s <= '\u9fa5':
            return True
    return False
