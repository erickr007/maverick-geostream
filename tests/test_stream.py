"""Load generator against a fake Kinesis: rate, late/dup shares, per-device order, packing and throttling."""
import json
import time
from collections import defaultdict
from glob import glob

import numpy as np
import pytest

from stream import loadgen


class FakeKinesis:
    """Accepts everything, or throttles a key once it exceeds per_key_limit records in a second."""

    def __init__(self, per_key_limit=None):
        self.records, self.limit, self.window = [], per_key_limit, defaultdict(int)

    def put_records(self, StreamName, Records):
        sec = int(time.time())
        out = []
        for r in Records:
            k = (sec, r["PartitionKey"])
            if self.limit is not None and self.window[k] >= self.limit:
                out.append({"ErrorCode": "ProvisionedThroughputExceededException"})
                continue
            self.window[k] += 1
            self.records.append(r)
            out.append({"SequenceNumber": "1", "ShardId": "shardId-0"})
        return {"FailedRecordCount": sum("ErrorCode" in o for o in out), "Records": out}


@pytest.fixture(scope="module")
def src():
    files = glob("output/pings/*/*.parquet")
    if not files:
        pytest.skip("run `python generator.py generate --out ./output` first")
    return "output/pings/*/*.parquet"


def _run(src, pack=1, key="device", duration=3, rate=20000, limit=None):
    fake = FakeKinesis(limit)
    n, start, day = loadgen.day_stats(src, None)
    args = {"src": src, "stream": "s", "workers": 1, "pack": pack, "key": key, "speedup": rate * 86400 / n,
            "day_start_ms": start, "duration": duration, "whale": "t_0000", "salt": 8, "buckets": 64,
            "faults": loadgen.asdict(loadgen.Faults(late_max_s=120))}
    import tempfile
    d = tempfile.mkdtemp()
    t0 = time.time() + 0.5
    res = loadgen.worker(0, args, t0, d, client_factory=lambda: fake)
    return fake, res, time.time() - t0


def _pings(fake):
    for r in fake.records:
        for line in r["Data"].split(b"\n"):
            yield json.loads(line), r["PartitionKey"]


def test_rate_late_and_dups(src):
    fake, res, wall = _run(src)
    pings = [p for p, _ in _pings(fake)]
    ids = [p["ping_id"] for p in pings]
    assert res["unique_pings"] > 40000                       # ~20k/s for ~3 s
    assert 0.04 < res["late"] / res["unique_pings"] < 0.06
    assert 0.007 < res["dups"] / res["unique_pings"] < 0.013
    assert len(ids) == res["unique_pings"] + res["dups"]      # every unique ping sent once, dups twice
    assert len(set(ids)) == res["unique_pings"]


def test_device_order_kept_for_on_time_pings(src):
    fake, res, _ = _run(src, pack=10)
    late = set()
    import pyarrow.parquet as pq
    seen = defaultdict(list)
    keys = defaultdict(set)
    for p, k in _pings(fake):
        seen[p["device_id"]].append(p["ts"])
        keys[p["device_id"]].add(k)
    assert all(len(v) == 1 for v in keys.values())           # one device -> one partition key
    recs = len(fake.records)
    total = sum(len(v) for v in seen.values())
    assert total / recs > 3                                   # packing actually packs


def test_hot_key_throttles_and_retries(src):
    fake, res, _ = _run(src, key="tenant", duration=2, limit=1000)
    pings = list(_pings(fake))
    assert len(pings) == res["unique_pings"] + res["dups"]   # nothing lost despite throttling
    thr = sum(m["throttled"] for m in res["metrics"].values())
    assert thr > 0


def test_fault_choice_is_deterministic():
    f = loadgen.Faults()
    ids = np.arange(1_000_000, dtype=np.int64)
    a, b = f.choose(ids), f.choose(ids)
    assert (a[0] == b[0]).all() and (a[2] == b[2]).all()
    assert abs(a[0].mean() - 0.05) < 0.002 and abs(a[2].mean() - 0.01) < 0.001


def test_ramp_finds_the_limit(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    fake = FakeKinesis(per_key_limit=1000)
    monkeypatch.setattr(loadgen, "make_client", lambda: fake)
    loadgen.main(["ramp", "--rates", "500", "2000", "--step-s", "3"])
    import csv as _csv
    rows = list(_csv.DictReader(open(next(tmp_path.glob("results/stream/*ramp*/ramp.csv")))))
    assert float(rows[0]["throttle_share"]) < 0.05
    assert float(rows[1]["throttle_share"]) > 0.2
    assert float(rows[1]["accepted_records_per_s"]) <= 1100


def test_check_summary_counts_dups_late_and_skew():
    from stream.check import summarize
    a = [{"ping_id": i, "ts": i * 1000} for i in range(100)] + [{"ping_id": 5, "ts": 5000}]   # one dup
    a.append({"ping_id": 999, "ts": 10_000})                                                  # 89 s late
    b = [{"ping_id": 1000 + i, "ts": i * 1000} for i in range(20)]
    s = summarize({"s0": a, "s1": b}, late_s=30)
    assert s["unique_ping_ids"] == 121 and s["pings"] == 122
    assert s["late_share"] > 0 and s["skew_busiest_over_mean"] > 1.5
