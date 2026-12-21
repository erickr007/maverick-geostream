"""Check what actually landed in the stream, and pull the stream's CloudWatch numbers for a run.

    python -m stream.check consume --stream geostream-pings --since-min 15 --seconds 60
    python -m stream.check metrics --stream geostream-pings --run results/stream/<run>

`consume` reads every shard from a point in time (like a consumer would), unpacks packed records, and reports:
  * pings per shard (skew = busiest shard / mean shard),
  * duplicate ping_ids it saw (the 1% retries; expect slightly under 1% if a retry fell outside the window),
  * late pings: event time more than --late-s behind the newest event time already seen on that shard. That
    is roughly what a Flink watermark with --late-s of bounded out-of-orderness would drop.

`metrics` pulls per-minute IncomingRecords, IncomingBytes and WriteProvisionedThroughputExceeded for the run's
time window, plus per-shard IncomingRecords (needs shard-level metrics, which infra/stream turns on), and
writes results/stream/<run>/cloudwatch.json.
"""
from __future__ import annotations

import argparse
import json
import os
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

REGION = os.environ.get("AWS_REGION", "us-east-1")


def _kinesis():
    import boto3
    return boto3.client("kinesis", region_name=REGION)


def shard_ids(c, stream: str) -> list[str]:
    ids, kw = [], {"StreamName": stream}
    while True:
        r = c.list_shards(**kw)
        ids += [s["ShardId"] for s in r["Shards"] if "EndingSequenceNumber" not in s["SequenceNumberRange"]]
        if not r.get("NextToken"):
            return ids
        kw = {"NextToken": r["NextToken"]}


def summarize(per_shard: dict[str, list[dict]], late_s: float) -> dict:
    """Pure function over decoded pings per shard, so tests can feed it directly."""
    counts = {s: len(v) for s, v in per_shard.items()}
    ids = Counter(p["ping_id"] for v in per_shard.values() for p in v)
    late = 0
    for v in per_shard.values():
        hi = None
        for p in v:  # arrival order on the shard
            if hi is not None and hi - p["ts"] > late_s * 1000:
                late += 1
            hi = p["ts"] if hi is None else max(hi, p["ts"])
    total = sum(counts.values())
    mean = total / max(1, len(counts))
    return {
        "pings": total,
        "unique_ping_ids": len(ids),
        "duplicate_share": round((total - len(ids)) / max(1, len(ids)), 4),
        "late_share": round(late / max(1, total), 4),
        "late_threshold_s": late_s,
        "shards": len(counts),
        "busiest_shard_pings": max(counts.values(), default=0),
        "skew_busiest_over_mean": round(max(counts.values(), default=0) / max(1e-9, mean), 2),
    }


def cmd_consume(a) -> None:
    c = _kinesis()
    start = datetime.now(timezone.utc) - timedelta(minutes=a.since_min)
    per_shard: dict[str, list[dict]] = defaultdict(list)
    its = {s: c.get_shard_iterator(StreamName=a.stream, ShardId=s, ShardIteratorType="AT_TIMESTAMP",
                                   Timestamp=start)["ShardIterator"] for s in shard_ids(c, a.stream)}
    t_end = time.time() + a.seconds
    while its and time.time() < t_end:
        for s in list(its):
            try:
                r = c.get_records(ShardIterator=its[s], Limit=10000)
            except c.exceptions.ProvisionedThroughputExceededException:
                time.sleep(0.2)   # 5 GetRecords calls per second per shard
                continue
            for rec in r["Records"]:
                for line in rec["Data"].split(b"\n"):
                    per_shard[s].append(json.loads(line))
            its[s] = r.get("NextShardIterator")
            if not its[s] or (not r["Records"] and r.get("MillisBehindLatest", 1) == 0):
                its.pop(s)  # caught up with this shard
        time.sleep(0.2)
    print(json.dumps(summarize(per_shard, a.late_s), indent=2))


def cmd_metrics(a) -> None:
    import boto3
    cw = boto3.client("cloudwatch", region_name=REGION)
    run = Path(a.run)
    summ = json.loads((run / "summary.json").read_text())
    end = datetime.fromtimestamp((run / "summary.json").stat().st_mtime, timezone.utc) + timedelta(minutes=2)
    begin = end - timedelta(seconds=summ["seconds"] + 300)
    dims = [{"Name": "StreamName", "Value": a.stream}]
    out = {"window": [begin.isoformat(), end.isoformat()], "stream": {}, "shards": {}}
    queries = []
    for i, m in enumerate(["IncomingRecords", "IncomingBytes", "WriteProvisionedThroughputExceeded"]):
        queries.append({"Id": f"s{i}", "Label": m, "ReturnData": True, "MetricStat": {
            "Metric": {"Namespace": "AWS/Kinesis", "MetricName": m, "Dimensions": dims},
            "Period": 60, "Stat": "Sum"}})
    c = _kinesis()
    shards = shard_ids(c, a.stream)
    for j, s in enumerate(shards):
        queries.append({"Id": f"h{j}", "Label": s, "ReturnData": True, "MetricStat": {
            "Metric": {"Namespace": "AWS/Kinesis", "MetricName": "IncomingRecords",
                       "Dimensions": dims + [{"Name": "ShardId", "Value": s}]},
            "Period": 60, "Stat": "Sum"}})
    results = []
    for k in range(0, len(queries), 500):
        results += cw.get_metric_data(MetricDataQueries=queries[k:k + 500], StartTime=begin, EndTime=end)["MetricDataResults"]
    for r in results:
        series = dict(zip([t.isoformat() for t in r["Timestamps"]], r["Values"]))
        (out["stream"] if r["Id"].startswith("s") else out["shards"])[r["Label"]] = series
    per_shard_total = {s: sum(v.values()) for s, v in out["shards"].items()}
    if per_shard_total and any(per_shard_total.values()):
        vals = sorted(per_shard_total.values())
        mean = sum(vals) / len(vals)
        out["shard_skew_busiest_over_mean"] = round(vals[-1] / mean, 2) if mean else None
        out["busiest_shard"] = max(per_shard_total, key=per_shard_total.get)
    thr = out["stream"].get("WriteProvisionedThroughputExceeded", {})
    out["throttled_records_total"] = sum(thr.values())
    (run / "cloudwatch.json").write_text(json.dumps(out, indent=2))
    print(json.dumps({k: v for k, v in out.items() if k not in ("stream", "shards")}, indent=2))


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("consume")
    c.add_argument("--stream", default="geostream-pings")
    c.add_argument("--since-min", type=float, default=15)
    c.add_argument("--seconds", type=int, default=60)
    c.add_argument("--late-s", type=float, default=30.0)
    c.set_defaults(func=cmd_consume)
    m = sub.add_parser("metrics")
    m.add_argument("--stream", default="geostream-pings")
    m.add_argument("--run", required=True)
    m.set_defaults(func=cmd_metrics)
    a = p.parse_args(argv)
    a.func(a)


if __name__ == "__main__":
    main()
