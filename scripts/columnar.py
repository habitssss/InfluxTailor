#!/usr/bin/env python3
"""Real ClickHouse, TimescaleDB and independent Parquet readback. No host mounts."""
import base64
from contextlib import contextmanager
import json
import os
import secrets
import subprocess
import tempfile
import time
from pathlib import Path

import pyarrow.parquet as pq
from targets import ROOT, docker, call, run

EX = ROOT/'examples/targets'
TS = 1710000000000000001
POINTS = (f'weather,room=A\\ B,site=上海 temperature=23.5,count=9007199254740993i,flag=false,info="a b",total=18446744073709551615u {TS}\n'
          f'weather,room=A\\ B,site=上海 temperature=0,count=-9223372036854775808i,flag=true,info="",total=0u {TS+1}\n')
FIELDS = {'temperature': 'float', 'count': 'int', 'flag': 'bool', 'info': 'string', 'total': 'uint'}


def verify(rows, name):
    expected = []
    for index, values in enumerate([[23.5, 9007199254740993, False, 'a b', 18446744073709551615],
                                    [0.0, -9223372036854775808, True, '', 0]]):
        for (key, typ), value in zip(FIELDS.items(), values):
            row = dict(time_ns=TS+index, measurement='weather', tags_json={'room':'A B','site':'上海'},
                       field_key=key, field_type=typ)
            row.update({t+'_value': value if typ == t else None for t in FIELDS.values()})
            expected.append(row)
    for row in rows:
        if isinstance(row['tags_json'], str):
            row['tags_json'] = json.loads(row['tags_json'])
    order = lambda row: (row['time_ns'],row['field_key'])
    if sorted(rows,key=order) != sorted(expected,key=order):
        raise RuntimeError((name,rows))
    print('PASS',name,len(rows),'typed field rows, adjacent ns, 64-bit boundaries and NULLs',flush=True)


@contextmanager
def instance(image, port, *env):
    args = [part for item in env for part in ('-e',item)]
    cid = docker('run','-d','--memory=2g','--cpus=2','-p',f'127.0.0.1::{port}',*args,image)
    try:
        yield cid,docker('port',cid,str(port))
    finally:
        docker('rm','-fv',cid)


def clickhouse(work, password):
    with instance('clickhouse/clickhouse-server:25.8-alpine',8123,'CLICKHOUSE_USER=tester',
                  'CLICKHOUSE_PASSWORD='+password,'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1') as (_,addr):
        url = 'http://'+addr
        os.environ['IT_AUTH']='Basic '+base64.b64encode(('tester:'+password).encode()).decode()
        def sql(q):
            return call(url+'/',q,{'Authorization':os.environ['IT_AUTH']})
        for _ in range(60):
            try:
                print('ClickHouse',sql('SELECT version()').strip())
                break
            except OSError:
                time.sleep(1)
        sql((EX/'clickhouse.sql').read_text())
        dest = dict(type='clickhouse',url=url,database='default',table='influx_points',authorization_env='IT_AUTH')
        for compress in (False,True):
            sql('TRUNCATE TABLE influx_points')
            run(work,data_path=str(work/'in.lp'),destination=dest,batch_size=1,write_workers=2,compress=compress)
            rows = sql('SELECT * FROM influx_points SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow')
            verify([json.loads(x) for x in rows.splitlines()],f'clickhouse gzip={compress}')


def timescale(work,password):
    with instance('timescale/timescaledb:2.20.3-pg17',5432,'POSTGRES_PASSWORD='+password,
                  'TIMESCALEDB_TELEMETRY=off') as (cid,addr):
        def sql(q):
            return docker('exec',cid,'psql','-U','postgres','-h','127.0.0.1','-At','-v','ON_ERROR_STOP=1','-c',q)
        for _ in range(60):
            if subprocess.run(['docker','exec',cid,'pg_isready','-h','127.0.0.1','-U','postgres'],
                              stdout=subprocess.DEVNULL).returncode == 0:
                break
            time.sleep(1)
        sql((EX/'timescaledb.sql').read_text())
        print('TimescaleDB',sql("SELECT extversion FROM pg_extension WHERE extname='timescaledb'"))
        os.environ['IT_PG_DSN']=f'postgres://postgres:{password}@{addr}/postgres?sslmode=disable'
        dest = dict(type='timescaledb',dsn_env='IT_PG_DSN',table='influx_points')
        for _ in range(2):
            run(work,data_path=str(work/'in.lp'),destination=dest,batch_size=1,checkpoint_path=str(work/'cp.json'))
        verify(json.loads(sql('SELECT json_agg(p) FROM influx_points p')),'timescaledb COPY + checkpoint')


def parquet_groups(work):
    # More than a row group; an identical tag on every row also detects row aliasing.
    src, out = work/'groups.lp', work/'groups.parquet'
    with src.open('w') as f:
        for i in range(100000):
            f.write(f'probe,room=A n={i}i {TS+i}\n')
    run(work, data_path=str(src), output_path=str(out), compress=True)
    pf = pq.ParquetFile(out)
    if pf.num_row_groups < 2 or pf.metadata.num_rows != 100000:
        raise RuntimeError('bad Parquet row groups')
    n = 0
    for batch in pf.iter_batches(columns=['time_ns','int_value']):
        for stamp, value in zip(*batch.to_pydict().values()):
            if stamp != TS+n or value != n:
                raise RuntimeError((n, stamp, value))
            n += 1
    if n != 100000:
        raise RuntimeError(n)
    print('PASS Parquet', pf.num_row_groups, 'row groups,', n, 'ordered timestamp/value pairs')


def main():
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        subprocess.run(['go','build','-o',work/'it','.'],cwd=ROOT,check=True)
        (work/'in.lp').write_text(POINTS)
        for compress in (False,True):
            out = work/f'{compress}.parquet'
            run(work,data_path=str(work/'in.lp'),output_path=str(out),compress=compress)
            verify(pq.read_table(out).to_pylist(), 'parquet '+pq.ParquetFile(out).metadata.row_group(0).column(0).compression)
        parquet_groups(work)
        clickhouse(work,secrets.token_hex(16))
        timescale(work,secrets.token_hex(16))


if __name__=='__main__':
    main()
