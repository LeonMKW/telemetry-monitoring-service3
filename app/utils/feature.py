# -*- coding: UTF-8 -*-
from collections import Counter

def feature_filter(points):
    # 特征三判二
    feature_counts = dict()
    feature_values = dict()
    for item in points:
        for feature in item:
            if feature == 'time':
                continue
            if feature not in feature_counts.keys():
                feature_counts[feature] = list()
            feature_counts[feature].append(item[feature])
    for feature_item in feature_counts:
        a = Counter(feature_counts[feature_item]).most_common(1)
        feature_values[feature_item] = a[0][0]
    return feature_values


if __name__ == '__main__':
    points = [{'time': '2020-07-18T23:57:52.080000Z', 'TMC002': 1.0, 'TMC007': 5227.0, 'TMC011': 1.0, 'TMC019': 1.0, 'TMC021': 1.0, 'TMC025': 1.786, 'TMC027': 29.550666679797928, 'TMC029': 1.0, 'TMC037': 0.0}, {'time': '2020-07-18T23:57:50.151000Z', 'TMC002': 1.0, 'TMC007': 5223.0, 'TMC011': 1.0, 'TMC019': 1.0, 'TMC021': 1.0, 'TMC025': 1.786, 'TMC027': 29.550666679797928, 'TMC029': 1.0, 'TMC037': 0.0}, {'time': '2020-07-18T23:57:50.101000Z', 'TMC002': 1.0, 'TMC007': 5225.0, 'TMC011': 1.0, 'TMC019': 1.0, 'TMC021': 1.0, 'TMC025': 1.812, 'TMC027': 29.550666679797928, 'TMC029': 1.0, 'TMC037': 0.0}]
    feature_filter(points)
