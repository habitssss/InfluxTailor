#!/usr/bin/env python3
"""Paced single-PID Linux soak. Use a private directory with it, lpgen and linux_soak.py."""
import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess as sp
import time
from linux_soak import docker, guard, HTTP, IMAGE, log, sql, verify, START


def run(seconds):
    guard()
    cid = docker('run','--rm','-d','--cpus=2','--memory=4g','--memory-swap=4g',
                 '--log-opt','max-size=10m','--log-opt','max-file=2',
                 '-e','INFLUXDB_REPORTING_DISABLED=true','-e','INFLUXDB_HTTP_LOG_ENABLED=false',
                 '-e','GOMAXPROCS=2','-p','127.0.0.1::8086','--entrypoint','timeout',
                 IMAGE,str(seconds+900),'influxd')
    try:
        url = 'http://'+docker('port',cid,'8086')
        if not re.fullmatch(r'http://127\.0\.0\.1:\d+',url):
            raise RuntimeError(url)
        for _ in range(60):
            try:
                with HTTP.open(url+'/ping',timeout=2):
                    break
            except OSError:
                time.sleep(1)
        sql(url,'create database soak',True)
        config = dict(data_path='-', batch_size=1000, max_retries=3,
                      destination=dict(type='influxdb1',url=url,database='soak'))
        Path('single.json').write_text(json.dumps(config))
        rows = seconds*1000
        with open('client.log','w') as out, sp.Popen(['nice','-n','10','./lpgen','-rows',str(rows),'-series','10000'],stdout=sp.PIPE) as gen, sp.Popen(
                ['nice','-n','10','./it','--config','single.json','--runtime-stats'],stdin=sp.PIPE,stderr=out) as cli:
            start = time.monotonic()
            log('started', pid=cli.pid, seconds=seconds)
            try:
                for tick in range(seconds):
                    if tick%60==0:
                        free,avail = guard()
                        status = Path(f'/proc/{cli.pid}/status').read_text()
                        rss = int(re.search(r'VmRSS:\s+(\d+)',status)[1])
                        log('sample',pid=cli.pid,rss_kib=rss,free=free,avail=avail,rows=tick*1000)
                    data = b''.join(gen.stdout.readline() for _ in range(1000))
                    if data.count(b'\n')!=1000:
                        raise RuntimeError('generator stopped')
                    cli.stdin.write(data)
                    cli.stdin.flush()
                    time.sleep(max(0,start+tick+1-time.monotonic()))
                cli.stdin.close()
                if cli.wait(timeout=120) or gen.wait(timeout=15):
                    raise RuntimeError('child failed')
            finally:
                for child in (cli,gen):
                    if child.poll() is None:
                        child.kill()
        text=Path('client.log').read_text()
        if f'read={rows} filtered=0 prepared={rows} http_accepted={rows} ' not in text:
            raise RuntimeError('unexpected client counters')
        verify(url,rows,START,rows)
        log('complete',pid=cli.pid,rows=rows,elapsed=time.monotonic()-start)
    finally:
        docker('rm','-fv',cid)
        log('removed')


def stop(*_):
    raise SystemExit(124)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,default=21600)
    seconds=parser.parse_args().seconds
    if not 10<=seconds<=43200 or seconds%10:
        parser.error('seconds must be 10..43200 and divisible by 10')
    os.environ['GOMAXPROCS']='2'
    signal.signal(signal.SIGALRM,stop)
    signal.signal(signal.SIGTERM,stop)
    signal.alarm(seconds+600)
    run(seconds)
