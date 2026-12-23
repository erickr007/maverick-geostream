"""Replay one simulated day of generator pings into Kinesis at a fixed rate, with late and duplicate pings.

    python -m stream.loadgen run  --src '/data/day/*.parquet' --stream geostream-pings --rate 50000 --duration 600
    python -m stream.loadgen run  --src ... --rate 50000 --duration 300 --key tenant      # hot-shard experiment
    python -m stream.loadgen ramp --stream geostream-pings --key-fixed whale --rates 200 400 600 800 1000 1200

How `run` works
  * Pings are read in event-time order (DuckDB ORDER BY ts) and keep their original ts and ping_id, so
    anything a consumer writes can be reconciled exactly against the generator output.
  * Event time is played back `speedup` times faster than real time; speedup is chosen so the send rate
    equals --rate. At 50k/s, one 143M-ping day plays in about 48 minutes.
  * 5% of pings are late: held back and sent `late_min_s`..`late_max_s` of EVENT time after their position
    in the stream (phones that were offline). 1% are sent twice: 70% within a second of wall time (an SDK
    retry after a timed-out PUT), 30% 1-10 event-time minutes later (an offline batch re-uploaded).
  * Late and duplicate choices are a hash of (ping_id, seed), so the same run picks the same pings.
  * --workers processes each own the devices with hash(device_id) % workers == i, so a device's pings always
    leave one process, in order, which keeps per-device order on the shard.
  * --pack N puts N pings (newline-delimited JSON) in one Kinesis record. The partition key is then a device
    bucket, not the device, so all of a device's pings still land on one shard.

Output: results/stream/<run>/ with per-second metrics (metrics.csv), a summary (summary.json) and the ground
truth week 4 reconciles against (late.parquet, dups.parquet).
"""
from __future__ import annotations

import argparse
import csv
import heapq
import json
import multiprocessing as mp
import os
import random
import time
from dataclasses import dataclass, asdict
from pathlib import Path

import numpy as np

REGION = os.environ.get("AWS_REGION", "us-east-1")
MAX_RECORDS_PER_CALL = 500
MAX_BYTES_PER_CALL = 5 * 1024 * 1024
MAX_RECORD_BYTES = 1024 * 1024
LINGER_S = 0.5          # longest a pack buffer waits to fill (the KPL's RecordMaxBufferedTime idea)
PACE_SLACK_S = 0.05     # send in ~50 ms slices rather than sleeping per ping
DAY_S = 86400
COLS = "ping_id, device_id, tenant_id, epoch_ms(ts) AS ts_ms, lat, lng, accuracy_m, speed_mps, platform, sdk_version, is_spoofed"


# ------------------------------------------------------------------ deterministic choices

def _mix(x: np.ndarray, seed: int) -> np.ndarray:
    """splitmix64 of (x ^ seed) -> uniform floats in [0, 1)."""
    z = (x.astype(np.uint64) ^ np.uint64(seed * 0x9E3779B97F4A7C15 & 0xFFFFFFFFFFFFFFFF))
    with np.errstate(over="ignore"):
        z = z + np.uint64(0x9E3779B97F4A7C15)
        z = (z ^ (z >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        z = z ^ (z >> np.uint64(31))
    return (z >> np.uint64(11)).astype(np.float64) / float(1 << 53)


@dataclass
class Faults:
    late_rate: float = 0.05
    late_min_s: float = 60.0        # event-time lateness range, seconds
    late_max_s: float = 1800.0
    dup_rate: float = 0.01
    dup_fast_share: float = 0.7     # retries within ~1 s of wall time; the rest come late
    seed: int = 42

    def choose(self, ping_ids: np.ndarray):
        u_late = _mix(ping_ids, self.seed)
        u_lag = _mix(ping_ids, self.seed + 1)
        u_dup = _mix(ping_ids, self.seed + 2)
        u_fast = _mix(ping_ids, self.seed + 3)
        late = u_late < self.late_rate
        lag_s = self.late_min_s + u_lag * (self.late_max_s - self.late_min_s)
        dup = u_dup < self.dup_rate
        fast = u_fast < self.dup_fast_share
        return late, lag_s, dup, fast


def device_bucket(device_ids) -> np.ndarray:
    """Stable bucket per device (crc32, not Python's salted hash)."""
    import zlib
    return np.fromiter((zlib.crc32(d.encode()) for d in device_ids), dtype=np.uint32, count=len(device_ids))


# ------------------------------------------------------------------ sending

class Sender:
    """Batches records into PutRecords calls, retries throttled records, and counts per second."""

    def __init__(self, client, stream: str, metrics: dict):
        self.c, self.stream, self.m = client, stream, metrics
        self.buf: list[dict] = []
        self.counts: list[int] = []
        self.buf_bytes = 0

    def add(self, data: bytes, key: str, pings: int = 1):
        size = len(data) + len(key)
        if len(self.buf) >= MAX_RECORDS_PER_CALL or self.buf_bytes + size > MAX_BYTES_PER_CALL:
            self.flush()
        self.buf.append({"Data": data, "PartitionKey": key})
        self.counts.append(pings)
        self.buf_bytes += size

    def flush(self):
        records, counts, self.buf, self.counts, self.buf_bytes = self.buf, self.counts, [], [], 0
        backoff = 0.05
        while records:
            sec = int(time.time())
            m = self.m.setdefault(sec, {"records": 0, "pings": 0, "bytes": 0, "throttled": 0, "errors": 0, "calls": 0})
            try:
                resp = self.c.put_records(StreamName=self.stream, Records=records)
            except Exception as e:  # whole call refused (rare): count and retry
                if "ProvisionedThroughputExceeded" in type(e).__name__ or "Throttl" in str(e):
                    m["throttled"] += len(records)
                else:
                    m["errors"] += len(records)
                time.sleep(backoff)
                backoff = min(backoff * 2, 2.0)
                continue
            m["calls"] += 1
            retry, retry_counts = [], []
            for rec, n, r in zip(records, counts, resp["Records"]):
                if "ErrorCode" in r:
                    if r["ErrorCode"] == "ProvisionedThroughputExceededException":
                        m["throttled"] += 1
                    else:
                        m["errors"] += 1
                    retry.append(rec)
                    retry_counts.append(n)
                else:
                    m["records"] += 1
                    m["pings"] += n
                    m["bytes"] += len(rec["Data"]) + len(rec["PartitionKey"])
            records, counts = retry, retry_counts
            if retry:
                time.sleep(backoff + random.random() * backoff)
                backoff = min(backoff * 2, 2.0)


class NullKinesis:
    """--dry-run: accept every record without a network call, to rehearse a run on a laptop."""

    def put_records(self, StreamName, Records):
        return {"FailedRecordCount": 0, "Records": [{"SequenceNumber": "0", "ShardId": "dry"} for _ in Records]}


def make_client():
    if os.environ.get("GEOSTREAM_DRY_RUN") == "1":
        return NullKinesis()
    import boto3
    from botocore.config import Config
    return boto3.client("kinesis", region_name=REGION,
                        config=Config(retries={"max_attempts": 2, "mode": "standard"}, max_pool_connections=50))


# ------------------------------------------------------------------ one worker

def _encode(row: dict) -> bytes:
    return json.dumps(row, separators=(",", ":")).encode()


def worker(i: int, args: dict, t0_wall: float | None, out_dir: str, client_factory=make_client,
           barrier=None) -> dict:
    import duckdb
    faults = Faults(**args["faults"])
    W, pack, key_mode = args["workers"], args["pack"], args["key"]
    speedup, day_start_ms, duration = args["speedup"], args["day_start_ms"], args["duration"]
    con = duckdb.connect()
    con.execute(f"SET threads={max(1, os.cpu_count() // W)}")
    con.execute("SET TimeZone='UTC'")
    end_ms = day_start_ms + int(duration * speedup * 1000)
    q = (f"SELECT {COLS} FROM read_parquet({args['src']!r}) "
         f"WHERE epoch_ms(ts) >= {day_start_ms} AND epoch_ms(ts) < {end_ms} "
         f"AND hash(device_id) % {W} = {i} ORDER BY ts")
    rel = con.sql(q)   # DuckDB 2.x streams with to_arrow_reader; 1.x with fetch_record_batch
    reader = (rel.to_arrow_reader(50_000) if hasattr(rel, "to_arrow_reader")
              else con.execute(q).fetch_record_batch(50_000))
    # Scanning and sorting a 143M-ping day takes ~20 s per worker before the first row comes out.
    # Read the first batch, wait until every worker has one, and only then start the clock, so no
    # worker starts behind schedule and bursts to catch up.
    batches = iter(reader)
    first = next(batches, None)
    if barrier is not None:
        barrier.wait()
    if t0_wall is None:
        t0_wall = time.time() + 0.5

    metrics: dict[int, dict] = {}
    sender = Sender(client_factory(), args["stream"], metrics)
    held: list[tuple[float, int, bytes, str]] = []   # (wall send time, tiebreak, data, key) for late + dups
    seq = 0
    pending: dict[str, list] = {}                    # pack buffers per partition key: [first_add, [data...]]
    late_rows, dup_rows = [], []
    sent_pings = sent_unique = 0

    def wall_of(ev_ms):
        return t0_wall + (ev_ms - day_start_ms) / 1000.0 / speedup

    def key_of(device, tenant, bucket):
        if key_mode == "tenant":
            return tenant
        if key_mode == "tenant-salted":       # the hot-shard fix that keeps a tenant's data grouped
            return f"{tenant}#{bucket % args['salt']}" if tenant == args["whale"] else tenant
        if pack > 1:   # a bucket this worker alone owns, so one device always maps to one key
            return f"b{(bucket % (args['buckets'] // W)) * W + i}"
        return device

    def emit(data: bytes, key: str):
        nonlocal sent_pings
        sent_pings += 1
        if pack == 1:
            sender.add(data, key)
            return
        b = pending.get(key)
        if b is None:
            b = pending[key] = [time.time(), []]
        b[1].append(data)
        if len(b[1]) >= pack:
            sender.add(b"\n".join(b[1]), key, len(b[1]))
            del pending[key]

    def flush_lingering(now, everything=False):
        for k in [k for k, b in pending.items() if everything or now - b[0] >= LINGER_S]:
            items = pending.pop(k)[1]
            sender.add(b"\n".join(items), k, len(items))

    def drain_held(now):
        while held and held[0][0] <= now:
            _, _, data, key = heapq.heappop(held)
            emit(data, key)

    import itertools
    for batch in itertools.chain([first] if first is not None else [], batches):
        cols = batch.to_pydict()
        n = len(cols["ping_id"])
        if n == 0:
            continue
        pids = np.asarray(cols["ping_id"], dtype=np.int64)
        late, lag_s, dup, fast = faults.choose(pids)
        lag_u = _mix(pids, faults.seed + 4)
        buckets = device_bucket(cols["device_id"])
        for j in range(n):
            if j % 2000 == 0 and pending:
                flush_lingering(time.time())
            ev = cols["ts_ms"][j]
            target = wall_of(ev)
            now = time.time()
            if target > now + PACE_SLACK_S:
                flush_lingering(now)
                sender.flush()
                time.sleep(target - now)
                now = time.time()
            if held and held[0][0] <= now:
                drain_held(now)
            row = {c: cols[c][j] for c in ("ping_id", "device_id", "tenant_id", "lat", "lng", "accuracy_m",
                                           "speed_mps", "platform", "sdk_version", "is_spoofed")}
            row["ts"] = ev
            data = _encode(row)
            key = key_of(row["device_id"], row["tenant_id"], int(buckets[j]))
            sent_unique += 1
            if late[j]:
                send_at = wall_of(ev + lag_s[j] * 1000)
                seq += 1
                heapq.heappush(held, (send_at, seq, data, key))
                late_rows.append((int(pids[j]), ev, float(lag_s[j])))
            else:
                emit(data, key)
            if dup[j]:
                base = wall_of(ev + (lag_s[j] * 1000 if late[j] else 0))
                # fast retries ~0.2-1 s of wall time (a timed-out PUT); slow ones 1-10 min of event time
                # (a phone re-uploading its offline batch)
                again = base + (0.2 + 0.8 * lag_u[j] if fast[j] else (60 + 540 * lag_u[j]) / speedup)
                seq += 1
                heapq.heappush(held, (again, seq, data, key))
                dup_rows.append((int(pids[j]), ev, bool(fast[j])))
        if time.time() - t0_wall > duration + 5:
            break
    # late pings and retries still held go out on schedule (capped at 2 minutes past the window)
    while held:
        wait = min(held[0][0], t0_wall + duration + 120) - time.time()
        if wait > PACE_SLACK_S:
            flush_lingering(time.time())
            sender.flush()
            time.sleep(wait)
        drain_held(max(time.time(), min(held[0][0], t0_wall + duration + 120)))
    flush_lingering(time.time(), everything=True)
    sender.flush()

    import pyarrow as pa, pyarrow.parquet as pq
    od = Path(out_dir)
    pq.write_table(pa.table({"ping_id": [r[0] for r in late_rows], "ts_ms": [r[1] for r in late_rows],
                             "lag_s": [r[2] for r in late_rows]}), od / f"late_{i:02d}.parquet")
    pq.write_table(pa.table({"ping_id": [r[0] for r in dup_rows], "ts_ms": [r[1] for r in dup_rows],
                             "fast_retry": [r[2] for r in dup_rows]}), od / f"dups_{i:02d}.parquet")
    return {"metrics": metrics, "t0": t0_wall, "sent_pings": sent_pings, "unique_pings": sent_unique,
            "late": len(late_rows), "dups": len(dup_rows)}


def _run_worker(payload):
    return worker(*payload)


# ------------------------------------------------------------------ commands

def day_stats(src: str, day: str | None) -> tuple[int, int, str]:
    import duckdb
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    if day is None:
        day = con.execute(f"SELECT min(ts)::DATE::VARCHAR FROM read_parquet({src!r})").fetchone()[0]
    start_ms = con.execute(f"SELECT epoch_ms(TIMESTAMPTZ '{day} 00:00:00+00')").fetchone()[0]
    n = con.execute(f"SELECT count(*) FROM read_parquet({src!r}) WHERE epoch_ms(ts) >= {start_ms} "
                    f"AND epoch_ms(ts) < {start_ms + DAY_S * 1000}").fetchone()[0]
    return n, start_ms, day


def write_results(out: Path, results: list[dict], meta: dict) -> dict:
    merged: dict[int, dict] = {}
    for r in results:
        for sec, m in r["metrics"].items():
            t = merged.setdefault(sec, {"records": 0, "pings": 0, "bytes": 0, "throttled": 0, "errors": 0, "calls": 0})
            for k, v in m.items():
                t[k] += v
    secs = sorted(merged)
    with open(out / "metrics.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["second", "records", "pings", "mb", "throttled", "errors", "calls"])
        for s in secs:
            m = merged[s]
            w.writerow([s - secs[0], m["records"], m["pings"], round(m["bytes"] / 1e6, 3),
                        m["throttled"], m["errors"], m["calls"]])
    # "Steady" = the run window only, trimmed 3 s at each end. After the window, late pings and slow
    # retries trickle out for up to (late_max_s / speedup) seconds; they are real sends but not the rate.
    t0 = int(min(r.get("t0") or secs[0] for r in results))
    win = [s for s in secs if t0 + 3 <= s < t0 + meta["duration"] - 3]
    steady = [merged[s] for s in win] or [merged[s] for s in secs]
    tot = lambda k: sum(r[k] for r in results)
    thr = sum(m["throttled"] for m in merged.values())
    summ = {
        **meta,
        "pings_sent": tot("sent_pings"), "unique_pings": tot("unique_pings"),
        "late_pings": tot("late"), "duplicate_sends": tot("dups"),
        "late_share": round(tot("late") / max(1, tot("unique_pings")), 4),
        "dup_share": round(tot("dups") / max(1, tot("unique_pings")), 4),
        "seconds": len(secs),
        "window_seconds": meta["duration"],
        "tail_seconds": max(0, secs[-1] - (t0 + meta["duration"])) if secs else 0,
        "window_pings": sum(merged[s]["pings"] for s in secs if s < t0 + meta["duration"]),
        "steady_records_per_s": round(float(np.median([m["records"] for m in steady])), 1),
        "steady_pings_per_s": round(float(np.median([m["pings"] for m in steady])), 1),
        "steady_mb_per_s": round(float(np.median([m["bytes"] for m in steady])) / 1e6, 3),
        "throttled_attempts": thr,
        "throttle_share": round(thr / max(1, thr + sum(m["records"] for m in merged.values())), 4),
        "avg_record_bytes": round(sum(m["bytes"] for m in merged.values()) / max(1, sum(m["records"] for m in merged.values())), 1),
        "avg_ping_bytes": round(sum(m["bytes"] for m in merged.values()) / max(1, sum(m["pings"] for m in merged.values())), 1),
        "pings_per_record": round(sum(m["pings"] for m in merged.values()) / max(1, sum(m["records"] for m in merged.values())), 2),
    }
    (out / "summary.json").write_text(json.dumps(summ, indent=2))
    return summ


def cmd_run(a) -> None:
    if a.dry_run:
        os.environ["GEOSTREAM_DRY_RUN"] = "1"   # inherited by the spawned workers
    total_day, start_ms, day = day_stats(a.src, a.day)
    speedup = a.rate * DAY_S / total_day
    run = a.name or f"{time.strftime('%Y%m%d-%H%M%S')}-{a.key}-p{a.pack}-{a.rate}"
    out = Path("results/stream") / run
    out.mkdir(parents=True, exist_ok=True)
    args = {"src": a.src, "stream": a.stream, "workers": a.workers, "pack": a.pack, "key": a.key,
            "speedup": speedup, "day_start_ms": start_ms, "duration": a.duration, "whale": a.whale,
            "salt": a.salt, "buckets": a.buckets, "faults": asdict(Faults(a.late_rate, a.late_min_s, a.late_max_s, a.dup_rate, seed=a.seed))}
    print(f"day {day}: {total_day:,} pings -> speedup {speedup:.1f}x, about "
          f"{int(a.rate * a.duration):,} pings over {a.duration}s on {a.workers} workers")
    ctx = mp.get_context("spawn")
    with ctx.Manager() as mgr, ctx.Pool(a.workers) as pool:
        barrier = mgr.Barrier(a.workers)
        print("workers are reading and sorting their share of the day; the clock starts when all are ready")
        results = pool.map(_run_worker, [(i, args, None, str(out), make_client, barrier) for i in range(a.workers)])
    meta = {k: v for k, v in args.items() if k not in ("faults",)} | {"day": day, "target_rate": a.rate, "run": run}
    summ = write_results(out, results, meta)
    print(json.dumps(summ, indent=2))


def cmd_ramp(a) -> None:
    """Push one partition key (so one shard) at rising rates and report where throttling starts."""
    client = make_client()
    payload = _encode({"ping_id": 0, "device_id": "d_ramp", "tenant_id": a.key_fixed, "ts": 0, "lat": 40.7,
                       "lng": -74.0, "accuracy_m": 8.0, "speed_mps": 1.2, "platform": "ios",
                       "sdk_version": "4.2.0", "is_spoofed": False})
    payload = b"\n".join([payload] * a.pack)
    out = Path("results/stream") / f"{time.strftime('%Y%m%d-%H%M%S')}-ramp-p{a.pack}"
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for rate in a.rates:
        metrics: dict[int, dict] = {}
        s = Sender(client, a.stream, metrics)
        per_tick = max(1, rate // 10)
        t_end = time.time() + a.step_s
        while time.time() < t_end:
            tick = time.time()
            for _ in range(per_tick):
                s.add(payload, a.key_fixed)
            s.flush()
            time.sleep(max(0.0, 0.1 - (time.time() - tick)))
        ok = sum(m["records"] for m in metrics.values())
        thr = sum(m["throttled"] for m in metrics.values())
        per_sec = sorted(m["records"] for m in metrics.values())
        acc = float(np.median(per_sec)) if per_sec else 0.0   # median second: retries spill past the step
        row = {"offered_records_per_s": rate, "offered_mb_per_s": round(rate * len(payload) / 1e6, 3),
               "accepted_records_per_s": round(acc, 1),
               "accepted_mb_per_s": round(acc * len(payload) / 1e6, 3),
               "throttle_share": round(thr / max(1, thr + ok), 3)}
        rows.append(row)
        print(row)
        time.sleep(2)   # let the shard's one-second buckets settle between steps
    with open(out / "ramp.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {out / 'ramp.csv'}")


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--src", required=True, help="Parquet glob for the pings, e.g. '/data/day/*.parquet'")
    r.add_argument("--day", help="simulated day to replay (default: the first day in --src)")
    r.add_argument("--stream", default="geostream-pings")
    r.add_argument("--rate", type=int, default=50_000, help="target pings per second")
    r.add_argument("--duration", type=int, default=600, help="seconds of wall time")
    r.add_argument("--workers", type=int, default=8)
    r.add_argument("--pack", type=int, default=1, help="pings per Kinesis record")
    r.add_argument("--buckets", type=int, default=1024, help="partition keys with --pack > 1 (multiple of --workers)")
    r.add_argument("--key", choices=["device", "tenant", "tenant-salted"], default="device")
    r.add_argument("--whale", default="t_0001", help="tenant to salt with --key tenant-salted")
    r.add_argument("--salt", type=int, default=32, help="sub-keys for the whale with --key tenant-salted")
    r.add_argument("--late-rate", type=float, default=0.05)
    r.add_argument("--late-min-s", type=float, default=60.0)
    r.add_argument("--late-max-s", type=float, default=1800.0)
    r.add_argument("--dup-rate", type=float, default=0.01)
    r.add_argument("--seed", type=int, default=42)
    r.add_argument("--name")
    r.add_argument("--dry-run", action="store_true", help="no Kinesis calls: rehearse pacing and faults locally")
    r.set_defaults(func=cmd_run)
    g = sub.add_parser("ramp")
    g.add_argument("--stream", default="geostream-pings")
    g.add_argument("--key-fixed", default="t_0001")
    g.add_argument("--pack", type=int, default=1)
    g.add_argument("--rates", type=int, nargs="+", default=[200, 400, 600, 800, 1000, 1200, 1600])
    g.add_argument("--step-s", type=int, default=20)
    g.set_defaults(func=cmd_ramp)
    a = p.parse_args(argv)
    a.func(a)


if __name__ == "__main__":
    main()
