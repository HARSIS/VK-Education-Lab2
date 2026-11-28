"""Повторяемая настройка REST API; зависимости только из stdlib."""
import json
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError


def call(url, method='GET', data=None):
    req = Request(url, method=method, data=None if data is None else json.dumps(data).encode(),
                  headers={'Content-Type': 'application/json'})
    try:
        with urlopen(req, timeout=15) as response:
            raw = response.read().decode()
            try:
                result = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                result = raw
            return response.status, result
    except HTTPError as exc:
        return exc.code, exc.read().decode()
    except (URLError, TimeoutError) as exc:
        return 0, str(exc)


def wait(url, predicate, seconds=240):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        code, result = call(url)
        if predicate(code, result):
            return result
        time.sleep(3)
    raise RuntimeError(f'Timeout {url}: {code} {result}')


def config(name):
    return json.loads(Path(__file__).with_name(name).read_text(encoding='utf-8'))


def connector():
    base = 'http://connect:8083/connectors'
    wait(base, lambda c, r: c == 200)
    code, result = call(base + '/robots-cdc/config', 'PUT', config('connector.json'))
    if code not in (200, 201):
        raise RuntimeError(f'Connector config: {code} {result}')
    wait(base + '/robots-cdc/status', lambda c, r: c == 200 and
         r['connector']['state'] == 'RUNNING' and len(r['tasks']) == 1 and
         all(t['state'] == 'RUNNING' for t in r['tasks']))
    print('Connector and task RUNNING')


def warehouse():
    base = 'http://lakekeeper:8181'
    check = base + '/catalog/v1/config?warehouse=robots'
    if call(check)[0] == 200:
        print('Warehouse already exists')
        return
    code, result = call(base + '/management/v1/bootstrap', 'POST', {'accept-terms-of-use': True})
    print('Bootstrap:', code)
    # На повторном запуске API может ответить конфликтом: проверяем создание склада отдельно.
    if code not in (200, 201, 204, 400, 409):
        raise RuntimeError(f'Bootstrap: {code} {result}')
    code, result = call(base + '/management/v1/warehouse', 'POST', config('warehouse.json'))
    if code not in (200, 201, 204) and call(check)[0] != 200:
        raise RuntimeError(f'Warehouse: {code} {result}')
    wait(check, lambda c, r: c == 200)
    print('Warehouse robots ready')


if __name__ == '__main__':
    {'connector': connector, 'warehouse': warehouse}[sys.argv[1]]()
