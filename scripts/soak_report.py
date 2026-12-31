#!/usr/bin/env python3
"""Read JSONL from linux_soak.py on stdin. Only count verified checkpoints."""
import json
import sys


def summary(lines):
    rows = size = rss = elapsed = duration = verified = checked_bytes = checks = 0
    disk = ram = None
    finished = removed = False
    for line in lines:
        rec = json.loads(line)
        event = rec['event']
        if event == 'accepted':
            rows += rec['rows']
            size += rec['bytes']
            rss = max(rss, rec['rss_kib'])
            disk = min(disk or rec['free'], rec['free'])
            ram = min(ram or rec['available'], rec['available'])
        elif event == 'checkpoint':
            if (rec['verified_rows'], rec['bytes']) != (rows, size):
                raise ValueError('inconsistent checkpoint')
            verified, checked_bytes = rows, size
            elapsed = rec['elapsed']
            duration += rec['write_seconds']
            checks += 1
        elif event == 'complete':
            finished = (verified, checked_bytes) == (rec['verified_rows'], rec['bytes'])
        elif event == 'removed':
            removed = True
    return dict(complete=finished, removed=removed, checkpoints=checks, verified_rows=verified,
                verified_lp_bytes=checked_bytes, accepted_pending_verification=rows-verified,
                checkpoint_elapsed_s=elapsed, verified_write_rows_s=round(verified/duration) if duration else None,
                max_completed_cli_rss_kib=rss, sampled_min_disk_free_bytes=disk, sampled_min_available_bytes=ram)


if __name__ == '__main__':
    print(json.dumps(summary(sys.stdin), indent=2))
