#!/usr/bin/env python3
"""Bounded soak in a new disposable InfluxDB 1.8 container; never uses an existing URL.
Run from a private Linux directory containing it and lpgen. See docs/linux-soak.md.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess as sp
import time
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

IMAGE = 'influxdb:1.8.10'
START = 1710000000000
SERIES = 10000
HTTP = build_opener(ProxyHandler({}))


def log(event, **values):
    print(json.dumps(dict(utc=time.strftime('%FT%TZ', time.gmtime()), event=event, **values)), flush=True)


def docker(*args):
    return sp.check_output(['docker', *args], text=True, timeout=60).strip()


def guard():
    free = shutil.disk_usage('.').free
    avail = int(re.search(r'MemAvailable:\s+(\d+)', Path('/proc/meminfo').read_text())[1])*1024
    if free < 20*2**30 or avail < 4*2**30:
        raise RuntimeError(f'safety threshold reached: disk={free} memory={avail}')
    return free, avail


def sql(url, stmt, write=False):
    query = urlencode(dict(q=stmt, db='soak', epoch='ns'))
    with HTTP.open(url+'/query?'+query, data=b'' if write else None, timeout=120) as r:
        result = json.load(r)['results'][0]
    if 'error' in result:
        raise RuntimeError(result['error'])
    if write:
        return
    data = result['series'][0]
    return [dict(zip(data['columns'], row)) for row in data['values']]


def batch(url, workers, start, rows):
    config = dict(data_path='-', batch_size=5000, write_workers=workers,
                  destination=dict(type='influxdb1', url=url, database='soak'))
    Path('job.json').write_text(json.dumps(config))
    t = time.monotonic()
    with sp.Popen(['nice', '-n', '10', './lpgen', '-rows', str(rows), '-series', str(SERIES),
                   '-start-ms', str(start)], stdout=sp.PIPE, stderr=sp.PIPE, text=False) as gen:
        try:
            cli = sp.run(['/usr/bin/time', '-f', 'rss_kib=%M', 'nice', '-n', '10', './it',
                          '--config', 'job.json'], stdin=gen.stdout, stderr=sp.PIPE,
                         text=True, timeout=300)
        finally:
            gen.stdout.close()
        output = gen.stderr.read().decode()
        if gen.wait(timeout=10) or cli.returncode or f'read={rows} filtered=0 prepared={rows} http_accepted={rows} ' not in cli.stderr:
            raise RuntimeError((output, cli.stderr))
    return dict(seconds=round(time.monotonic()-t, 3), rows=rows,
                bytes=int(re.search(r'bytes=(\d+)', output)[1]),
                rss_kib=int(re.search(r'rss_kib=(\d+)', cli.stderr)[1]))


def verify(url, rows, first, part_rows):
    counts = sql(url, 'select count(*) from telemetry')
    point = sql(url, "select * from telemetry where device='sensor-9999' order by time desc limit 1")
    # Each part resets generator values but advances the timestamp range.
    i = part_rows-1
    if counts != [dict(time=0, count_load=rows, count_value=rows, count_voltage=rows)] or point != [dict(
            time=(first+(rows-1)//SERIES)*1000000, device='sensor-9999', plant='simulation', rack='r15', zone='test',
            load=i % 101, value=i * 7919 % 10000, voltage=215 + i % 21)]:
        raise RuntimeError((counts, point))
    log('verified', counts=counts, last=point)


def run(args):
    guard()
    # Automatic expiry also reclaims the anonymous data volume if the harness is lost.
    cid = docker('run', '--rm', '-d', '--cpus=2', '--memory=4g', '--memory-swap=4g',
                 '--log-opt', 'max-size=10m', '--log-opt', 'max-file=2',
                 '-e', 'INFLUXDB_REPORTING_DISABLED=true', '-e', 'INFLUXDB_HTTP_LOG_ENABLED=false',
                 '-e', 'GOMAXPROCS=2', '-p', '127.0.0.1::8086', '--entrypoint', 'timeout',
                 IMAGE, '13500', 'influxd')
    log('container', id=cid[:12], image=IMAGE)
    try:
        url = 'http://'+docker('port', cid, '8086')
        if not re.fullmatch(r'http://127\.0\.0\.1:\d+', url):
            raise RuntimeError(url)
        for _ in range(30):
            try:
                with HTTP.open(url+'/ping', timeout=2):
                    break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError('database not ready')
        t = time.monotonic()
        total = size = 0
        for epoch in range(args.epochs):
            guard()
            sql(url, 'create database soak', True)
            start = time.monotonic()
            first = START+epoch*args.parts*args.rows//SERIES
            for part in range(args.parts):
                free, mem = guard()
                result = batch(url, args.workers, first+part*args.rows//SERIES, args.rows)
                log('accepted', epoch=epoch, part=part, workers=args.workers, free=free, available=mem, **result)
                size += result['bytes']
            write_seconds = time.monotonic()-start
            verify(url, args.parts*args.rows, first, args.rows)
            total += args.parts*args.rows
            log('checkpoint', epoch=epoch, verified_rows=total, bytes=size,
                db_kib=int(docker('exec', cid, 'du', '-sk', '/var/lib/influxdb').split()[0]),
                write_seconds=round(write_seconds, 3), elapsed=round(time.monotonic()-t, 3))
            sql(url, 'drop database soak', True)
        log('complete', verified_rows=total, bytes=size, elapsed=round(time.monotonic()-t, 3))
    finally:
        docker('rm', '-fv', cid)
        log('removed')


def stop(*_):
    raise SystemExit(124)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--epochs', type=int, default=1, choices=range(1, 91))
    p.add_argument('--parts', type=int, default=1, choices=range(1, 10))
    p.add_argument('--rows', type=int, default=1000000, choices=[1000000, 5000000])
    p.add_argument('--workers', type=int, default=4, choices=range(1, 9))
    os.environ['GOMAXPROCS'] = '2'
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGALRM, stop)
    signal.alarm(13200)
    run(p.parse_args())
