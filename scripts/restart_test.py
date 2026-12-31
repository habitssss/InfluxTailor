#!/usr/bin/env python3
"""Kill a client mid-batch, restart only the disposable DB, then inject lost ACK/429/503."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import time
from targets import ROOT, TARGETS, call, docker, server


def main():
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp)
        subprocess.run(['go','build','-o',work/'it','.'], cwd=ROOT, check=True)
        with server(*TARGETS['influxdb1'], include_id=True) as (db, cid):
            call(db+'/query','q=CREATE DATABASE test')
            blocked, release = threading.Event(), threading.Event()
            requests = []

            class Handler(BaseHTTPRequestHandler):
                def do_POST(self):
                    data = self.rfile.read(int(self.headers['Content-Length'])).decode()
                    requests.append(data)
                    n = len(requests)
                    if n == 3:
                        blocked.set()
                        release.wait(20)
                        return
                    if n in (4,5):
                        self.send_response(429 if n == 4 else 503)
                        self.send_header('Retry-After','1')
                        self.end_headers()
                        return
                    call(db+self.path,data)
                    if n == 6:  # committed, reply deliberately lost
                        return
                    self.send_response(204)
                    self.end_headers()

            with HTTPServer(('127.0.0.1',0), Handler) as proxy:
                threading.Thread(target=proxy.serve_forever,daemon=True).start()
                conf = dict(data_path='input.lp', batch_size=1000, checkpoint_path='state.json', max_retries=4,
                            destination=dict(type='influxdb1',url='http://127.0.0.1:%s'%proxy.server_port,database='test'))
                (work/'job.json').write_text(json.dumps(conf))
                base = 1710000000000000000
                (work/'input.lp').write_text(''.join(f'restart,tag=one x={n}i {base+n}\n' for n in range(10000)))
                cmd = ['./it','--config','job.json']
                proc = subprocess.Popen(cmd,cwd=work)
                try:
                    if not blocked.wait(20):
                        raise RuntimeError('third batch not sent')
                finally:
                    proc.kill()
                    proc.wait()
                    release.set()
                docker('restart',cid)
                db = 'http://'+docker('port',cid,'8086')
                for _ in range(60):
                    try:
                        call(db+'/ping')
                        break
                    except OSError:
                        time.sleep(1)
                for _ in range(2):
                    subprocess.run(cmd,cwd=work,check=True,timeout=60)
                proxy.shutdown()
                data = json.loads(call(db+'/query',q='select x from restart order by time',db='test',epoch='ns'))
                values = data['results'][0]['series'][0]['values']
                if values != [[base+i,i] for i in range(10000)] or len(requests)!=14 or len(set(requests[2:7]))!=1:
                    raise RuntimeError((len(requests),len(values)))
                print('PASS kill / restart / 429 / 503 / lost ACK / completed rerun: 10000 exact rows')


if __name__=='__main__':
    main()
