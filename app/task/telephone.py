import requests


def telephone_call_get(url='https://api.github.com/events'):
    r = requests.get(url)
    print(r.text)


def telephone_call_post(url='https://httpbin.org/post', data={'key': 'value'}):
    r = requests.post(url, data)
    print(r.text)
