#!/usr/bin/env python3
"""Disposable local InfluxDB 1.8 write test. Verify stored counts and a row."""
import argparse
import json
import subprocess
import tempfile
import time
from pathlib import Path
from targets import ROOT, TARGETS, call, server, run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--compare-adaptive', action='store_true')
    args = parser.parse_args()
    cases = [(4,False),(4,True),(4,True),(4,False)] if args.compare_adaptive else [(n,False) for n in (1,4,4,1)]
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        subprocess.run(['go', 'build', '-o', work/'it', '.'], cwd=ROOT, check=True)
        with (work/'in.lp').open('wb') as out:
            subprocess.run(['go', 'run', './cmd/lpgen', '-rows', '1000000',
                            '-series', '10000'], cwd=ROOT, stdout=out, check=True)
        for workers, adaptive in cases:
            with server(*TARGETS['influxdb1']) as url:
                call(url+'/query', 'q=CREATE DATABASE test')
                start = time.monotonic()
                run(work, data_path=str(work/'in.lp'), write_workers=workers, batch_size=5000, adaptive=adaptive,
                    destination=dict(type='influxdb1', url=url, database='test'))
                elapsed = time.monotonic() - start

                def query(sql):
                    data = json.loads(call(url+'/query', q=sql, db='test', epoch='ns'))
                    rows = data['results'][0]['series'][0]
                    return [dict(zip(rows['columns'], row)) for row in rows['values']]

                counts = query('select count(*) from telemetry')
                point = query("select * from telemetry where device='sensor-9999' order by time desc limit 1")
                i = 999999
                if counts != [dict(time=0, count_load=1000000, count_value=1000000, count_voltage=1000000)] or point != [dict(
                        time=1710000000099000000, device='sensor-9999', plant='simulation', rack='r15', zone='test',
                        load=i % 101, value=i * 7919 % 10000, voltage=215 + i % 21)]:
                    raise RuntimeError((counts, point))
                print(f'PASS workers={workers} adaptive={adaptive} wall={elapsed:.3f}s rows/s={1000000/elapsed:.0f}', flush=True)


if __name__ == '__main__':
    main()
