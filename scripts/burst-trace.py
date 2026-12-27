"""Read Go 1.26 'go tool trace -d=parsed' on stdin. Emit write waves as CSV.

The selection burst fixture separates source writes from archive traffic.
These checks rely on one WAL writer and 64 durable versions in each window.
Scheduler and GC overlaps are not additive with collect or sync wall time.
"""
import csv
import re
import sys

EVENT = re.compile(r'^M=-?\d+ P=-?\d+ G=(-?\d+) (\w+) Time=(\d+) (.*)$')
STATE = re.compile(r'GoID=(\d+) (\w+)->(\w+)')
REQUESTS = re.compile(r'Category="wal.requests" Message="(\d+)"')


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def parse(lines):
    start = pause = None
    windows = []
    for line in lines:
        if not line.startswith("M="):
            continue
        event = EVENT.match(line)
        if not event:
            continue
        gid, kind, ns, fields = event.groups()
        now = int(ns)
        if 'Name="stop-the-world (GC ' in fields:
            if kind == "RangeBegin":
                pause = now
            elif kind == "RangeEnd" and pause is not None:
                if start is not None:
                    gc += now - max(pause, start)
                pause = None
        if kind == "RegionBegin" and 'Type="burst.write"' in fields:
            check(start is None, "nested write waves")
            start = now
            gc = 0
            writer = None
            ready = {}
            delay = {}
            pending = {}
            durations = {"wal.collect": [], "wal.sync": []}
            batches = []
        if start is None:
            continue
        if kind == "StateTransition":
            state = STATE.match(fields)
            if state:
                target, old, new = state.groups()
                if new == "Runnable":
                    ready[target] = now
                elif old == "Runnable" and target in ready:
                    delay[target] = delay.get(target, 0) + now - ready.pop(target)
        if kind == "Log":
            count = REQUESTS.search(fields)
            if count:
                check(gid == writer, "batch logged by another writer")
                batches.append(int(count[1]))
        if kind not in ("RegionBegin", "RegionEnd"):
            continue
        for name in durations:
            if f'Type="{name}"' not in fields:
                continue
            check(writer in (None, gid), "multiple WAL writers in write wave")
            writer = gid
            if kind == "RegionBegin":
                check(not pending, "overlapping WAL stages")
                pending[name] = now
            else:
                check(name in pending, "missing WAL stage start")
                durations[name].append(now - pending.pop(name))
        if kind != "RegionEnd" or 'Type="burst.write"' not in fields:
            continue
        syncs = durations["wal.sync"]
        collect = durations["wal.collect"]
        check(not pending and len(syncs) == len(collect) == len(batches), "incomplete WAL trace")
        check(sum(batches) == 64, "missing versions")
        windows.append(dict(wave=len(windows)+1, batches="+".join(map(str, batches)),
                            wall_ns=now-start, collect_ns=sum(collect), sync_ns=sum(syncs),
                            longest_sync_ns=max(syncs), wal_runnable_ns=delay.get(writer, 0),
                            gc_stop_ns=gc))
        start = None
    check(start is None and len(windows) == 24, "expected 24 complete write waves")
    return windows


if __name__ == "__main__":
    rows = parse(sys.stdin)
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
