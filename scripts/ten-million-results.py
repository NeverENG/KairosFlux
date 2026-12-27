"""Validate one compare-ten-million.sh run and export its measured counters."""
import argparse
import json
import re
from pathlib import Path

ORDER = ("base-1", "current-1", "current-2", "base-2")
COUNTS = dict(build=1, open=1, audit=1, first=1, select=32, watch=1024, revision=100)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def counters(line):
    return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}


def only(pattern, text):
    matches = re.findall(pattern, text, re.MULTILINE)
    require(len(matches) == 1, f"expected one match for {pattern}")
    return matches[0]


def cycle(text):
    phases = {}
    for name, line in re.findall(r"phase=(\w+) (.*)", text):
        values = counters(line)
        require(name not in phases and values["n"] == COUNTS[name], name)
        require(values["ns"] > 0 and values["p50"] <= values["p95"] <= values["p99"], name)
        require("bytes" in values and "allocs" in values, name)
        phases[name] = values
    require(phases.keys() == COUNTS.keys() and re.search(r"reopened=101$", text, re.MULTILINE), "incomplete audit")
    files = counters(only(r"tables=611 primary=\d+ terms=\d+$", text))
    probe = counters(only(r"indexBytes=\d+ candidates=\d+ anchors=\d+ verified=\d+$", text))
    return dict(phases=phases, files=files, probe=probe, reopened=101)


def mixed(text):
    only(r"rows=10000000 tables=611$", text)
    require("verified 201 source versions and archived snapshots after reopen" in text,
            "missing restart check")
    line, = [s.split() for s in text.splitlines() if " ns/op" in s]
    require(line[0].startswith("BenchmarkMixedTenMillion") and line[1] == "200", "wrong batch count")
    stats = {k: float(v) for v, k in zip(line[2::2], line[3::2])}
    for stage in ("write", "overlap", "publish"):
        lat = [stats[f"{stage}-p{p}-ms"] for p in (50, 95, 99)]
        require(lat == sorted(lat), stage)
    require(stats["ops/s"] > 0 and stats["B/op"] > 0 and stats["allocs/op"] > 0, "missing counters")
    return dict(batches=200, operations_per_batch=20, stats=stats, reopened=201)


def burst(text):
    only(r"rows=10000000 tables=611$", text)
    groups = {}
    for name, n in dict(writes=1536, stable=432, lateStable=48, changed=144, lateChanged=16).items():
        line = only(rf"group={name} n={n} p50=.* ms$", text)
        lat = {k: float(v) for k, v in re.findall(r"(p\d+)=([0-9.]+)", line)}
        require(lat["p50"] <= lat["p95"] <= lat["p99"], name)
        groups[name] = dict(n=n, **lat)
    totals = only(r"checked=672 versions=1600 http/s=.*$", text)
    stats = {k: float(v) for k, v in re.findall(r"([\w/]+)=([0-9.]+)", totals)}
    for k in ("http/s", "versions/s", "B/req", "allocs/req"):
        require(stats[k] > 0, k)
    return dict(latency_ms=groups, stats=stats)


def read_round(directory, label, parse):
    text = (directory / f"{label}.log").read_text()
    require("PASS" in text.splitlines() and "FAIL" not in text, f"{label} failed")
    sample = (directory / f"{label}.metrics").read_text()
    free = [int(v) for v in re.findall(r"availableKiB=(\d+)", sample)]
    rss_samples = re.findall(r"rssKiB=(\d+)", sample)
    require(free and rss_samples, f"{label} missing resource samples")
    mac = re.search(r"(\d+)\s+maximum resident set size", text)
    linux = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", text)
    require(mac or linux, "missing peak RSS")
    rss = int(mac[1]) if mac else int(linux[1]) * 1024
    return dict(run=label, peak_rss_bytes=rss, min_free_kib=min(free),
                resource_samples=len(rss_samples), **parse(text))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    directory = parser.parse_args().directory
    header, *environment = (directory / "environment.txt").read_text().splitlines()
    mode, base, current = header.split()
    parse = {"cycle": cycle, "mixed": mixed, "burst": burst}[mode]
    order = ("current-1", "base-1", "base-2", "current-2") if mode == "burst" else ORDER
    rounds = [read_round(directory, label, parse) for label in order]
    print(json.dumps(dict(mode=mode, base=base, current=current, environment=environment,
                          logical_keys=10_000_000, rounds=rounds), indent=2))


if __name__ == "__main__":
    main()
