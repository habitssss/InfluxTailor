#!/usr/bin/env python3
"""Linux read-only ABBA test on two or more independent local block devices."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile
import time


def disks(path):
    source = subprocess.check_output(['findmnt','-n','-o','SOURCE','-T',str(path)],text=True).strip()
    if not source.startswith('/dev/') or '[' in source:
        raise SystemExit(f'unsupported or unverified filesystem on {path}')
    devices = subprocess.check_output(['lsblk','-snro','NAME,TYPE',source],text=True).splitlines()
    names = {line.split()[0] for line in devices if line.endswith(' disk')}
    if not names:
        raise SystemExit('cannot identify backing devices')
    return names


def io_stats(names):
    return {n:int((Path('/sys/block')/n/'stat').read_text().split()[2])*512 for n in names}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('inputs',nargs='+',type=Path)
    p.add_argument('--binary',default='./it')
    args=p.parse_args()
    if not 2<=len(args.inputs)<=8:
        p.error('provide 2 to 8 read-only input roots')
    seen=set()
    for path in args.inputs:
        names=disks(path)
        if seen & names:
            p.error('inputs share a backing disk; refusing a misleading result')
        seen.update(names)
    expected=None
    with tempfile.TemporaryDirectory() as d:
        for workers in (1,len(args.inputs),len(args.inputs),1):
            cfg=Path(d)/'read.json'
            cfg.write_text(json.dumps(dict(data_paths=list(map(str,args.inputs)),read_workers=workers,output_path=str(Path(d)/'unused.lp'))))
            before=io_stats(seen)
            t=time.monotonic()
            proc=subprocess.run([args.binary,'--config',cfg,'--dry-run'],stderr=subprocess.PIPE,text=True)
            elapsed=time.monotonic()-t
            if proc.returncode:
                raise SystemExit(proc.stderr)
            counts=re.search(r'files=(\d+) read=(\d+) filtered=(\d+) prepared=(\d+)',proc.stderr).groups()
            if counts!= (expected or counts) or int(counts[3])==0:
                raise SystemExit('missing or inconsistent points')
            expected=counts
            delta={n:b-before[n] for n,b in io_stats(seen).items()}
            print(json.dumps(dict(workers=workers,seconds=elapsed,counts=counts,device_read_bytes=delta,
                                  all_devices_active=all(x>0 for x in delta.values()))),flush=True)


if __name__=='__main__':
    main()
