#!/usr/bin/env python3
"""Export from a disposable InfluxDB 2, import via presets and verify stored values."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ('influxdb:2.7.12-alpine', 8086, '/api/v2/setup')
TARGETS = {
    'influxdb1': ('influxdb:1.8.10', 8086, '/ping'),
    'influxdb3': ('influxdb@sha256:99894fb21b9e988f24194a33801e375d94cd1c2fd9611ec248e76493eaed028f',
                  8181, '/health', 'influxdb3', 'serve', '--node-id', 'it',
                  '--object-store', 'memory', '--without-auth'),
    'questdb': ('questdb/questdb:9.2.0', 9000, '/ping'),
    'victoriametrics': ('victoriametrics/victoria-metrics:v1.128.0', 8428, '/health'),
    'greptimedb': ('greptime/greptimedb:v0.17.0', 4000, '/health', 'standalone',
                   'start', '--http-addr', '0.0.0.0:4000'),
}
# Distinct measurements: Flux exports one LP row per field, not a wide row.
VALUES = {'heat': ('23.5', 23.5), 'units': ('42i', 42), 'enabled': ('true', True),
          'message': ('"a b"', 'a b'), 'unsignedval': ('123u', 123)}
HTTP = build_opener(ProxyHandler({}))


def call(url, data=None, headers=None, **params):
    if params:
        url += '?' + urlencode(params)
    req = Request(url, None if data is None else data.encode(), headers or {})
    with HTTP.open(req, timeout=10) as r:
        return r.read().decode()


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()


@contextlib.contextmanager
def server(image, port, health, *cmd, include_id=False):
    cid = docker('run', '-d', '-p', f'127.0.0.1::{port}', image, *cmd)
    try:
        url = 'http://' + docker('port', cid, str(port))
        print(image, url, flush=True)
        for _ in range(90):
            try:
                call(url + health)
                break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError(f'{image} not ready')
        yield (url, cid) if include_id else url
    finally:
        docker('rm', '-fv', cid)


def stamp(sec):
    return time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(sec))


def run(work, **job):
    path = work / 'job.yml'
    path.write_text(json.dumps(job))  # JSON is a subset of YAML
    subprocess.run([work / 'it', '--config', path], check=True)


def export(work, sec):
    with server(*SOURCE) as url:
        token = secrets.token_hex(32)
        call(url + '/api/v2/setup', json.dumps(dict(username='tester', token=token,
             password=secrets.token_hex(16), org='lab', bucket='src')),
             {'Content-Type': 'application/json'})
        lp = ''.join(f'{name},room=A sample={v} {sec}123456789\n'
                     for name, (v, _) in VALUES.items())
        call(url + '/api/v2/write', lp, {'Authorization': 'Token ' + token},
             org='lab', bucket='src', precision='ns')
        os.environ['IT_SOURCE_TOKEN'] = token
        run(work, influxdb2_source=dict(url=url, org='lab', bucket='src',
            token_env='IT_SOURCE_TOKEN'), start=stamp(sec)+'Z', end=stamp(sec+1)+'Z',
            output_path=str(work / 'export.lp'))
        del os.environ['IT_SOURCE_TOKEN']
        if sorted((work / 'export.lp').read_text().splitlines()) != sorted(lp.splitlines()):
            raise RuntimeError('unexpected LP export')


def readback(kind, url, name, sec):
    sql = 'select * from ' + name
    ns = sec * 10**9 + 123456789
    if kind == 'influxdb1':
        r = json.loads(call(url+'/query', q=sql, db='test', epoch='ns'))['results'][0]['series'][0]
        row, cols, ts = r['values'], r['columns'], {'time': ns}
    elif kind == 'influxdb3':
        rows = json.loads(call(url+'/api/v3/query_sql', db='test', q=sql, format='json'))
        return rows, {'time': stamp(sec)+'.123456789'}
    elif kind == 'questdb':
        r = json.loads(call(url+'/exec', query=sql))
        row, cols = r['dataset'], [c['name'] for c in r['columns']]
        ts = {'timestamp': stamp(sec)+'.123456Z'}
    elif kind == 'greptimedb':
        r = json.loads(call(url+'/v1/sql', db='public', sql=sql, epoch='ns'))['output'][0]['records']
        row, cols = r['rows'], [c['name'] for c in r['schema']['column_schemas']]
        ts = {'ts': ns}
    else:
        result = call(url+'/api/v1/export', **{'match[]': name+'_sample'})
        rows = []
        for line in result.splitlines():
            r = json.loads(line)
            rows.extend(dict(room=r['metric']['room'], sample=v, ms=t)
                        for t, v in zip(r['timestamps'], r['values']))
        return rows, {'ms': ns // 10**6}
    return [dict(zip(cols, values)) for values in row], ts


def verify(kind, url, name, sec):
    for _ in range(30):  # WAL application / metric visibility may lag the write
        try:
            rows, ts = readback(kind, url, name, sec)
            if rows:
                break
        except (OSError, KeyError, IndexError):
            if _ == 29:
                raise
        time.sleep(1)
    expected = dict(room='A', sample=VALUES[name][1], **ts)
    if rows != [expected] or type(rows[0]['sample']) is not type(expected['sample']):
        raise RuntimeError(f'{name}: got {rows}, expected {expected}')
    print('PASS', kind, name, rows, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gzip', action='store_true')
    parser.add_argument('--target', choices=TARGETS, action='append')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        subprocess.run(['go', 'build', '-o', work/'it', '.'], cwd=ROOT, check=True)
        sec = int(time.time()) - 60
        export(work, sec)
        for kind in args.target or TARGETS:
            with server(*TARGETS[kind]) as url:
                dest = dict(type=kind, url=url)
                names = list(VALUES)
                if kind in ("questdb", "victoriametrics"):
                    dest["allow_precision_loss"] = True
                if kind in ('influxdb1', 'influxdb3'):
                    dest['database'] = 'test'
                if kind == 'influxdb1':
                    call(url+'/query', 'q=CREATE DATABASE test')
                if kind == 'greptimedb':
                    dest['database'] = 'public'
                if kind in ('influxdb1', 'questdb'):
                    names.remove('unsignedval')
                if kind == 'victoriametrics':
                    names = ['heat', 'units', 'unsignedval']
                run(work, data_path=str(work/'export.lp'), destination=dest,
                    measurements=names, compress=args.gzip)
                for name in names:
                    verify(kind, url, name, sec)


if __name__ == '__main__':
    main()
