"""Iceberg steps, one subcommand each, run in this order:

    python -m lake.iceberg create   --bucket BUCKET   # CTAS days 1-6 from layout b into an Iceberg table
    python -m lake.iceberg reconcile                  # same answers as the Hive table? (must print 0 / 0)
    python -m lake.iceberg stream                     # land day 7 as 96 fifteen-minute INSERTs (like a stream)
    python -m lake.iceberg files                      # file count and average size per day
    python -m lake.iceberg snapshots                  # snapshot history
    python -m lake.iceberg optimize                   # compact small files (BIN_PACK)
    python -m lake.iceberg timetravel --snapshot ID   # read day 7 as it was at an older snapshot
    python -m lake.iceberg schema                     # add a column and rename one: metadata only
    python -m lake.iceberg vacuum                     # expire old snapshots and delete unreferenced files

Benchmark it like the Hive layouts: `python -m lake.bench run --tables pings_ice`.
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timedelta

from lake import athena

TABLE = "pings_ice"
STREAM_DAY = "2026-01-07"
SELECT = ("ping_id, device_id, tenant_id, CAST(ts AS timestamp(6)) AS ts, lat, lng, accuracy_m, speed_mps, "
          "platform, sdk_version, is_spoofed")


def show(r: dict) -> None:
    if r.get("columns"):
        print(" | ".join(r["columns"]))
        for row in r["rows"]:
            print(" | ".join("" if v is None else v for v in row))
    print(f"-- {r['total_ms']} ms, {r['bytes_scanned'] / 1e9:.3f} GB scanned, ${r['cost_usd']:.4f}")


def create(args) -> None:
    sql = f"""CREATE TABLE {TABLE}
WITH (table_type = 'ICEBERG', is_external = false, location = 's3://{args.bucket}/iceberg/{TABLE}/',
      partitioning = ARRAY['day(ts)'], format = 'PARQUET', write_compression = 'ZSTD')
AS SELECT {SELECT} FROM pings_b WHERE dt < '{STREAM_DAY}'"""
    show(athena.run(sql, fetch=False))


def reconcile(args) -> None:
    sql = f"""WITH
hive AS (SELECT dt AS day, tenant_id, count(*) AS n, count(DISTINCT device_id) AS devices,
                sum(CAST(is_spoofed AS integer)) AS spoofed, checksum(ping_id) AS ids
         FROM pings_b WHERE dt < '{STREAM_DAY}' GROUP BY 1, 2),
ice  AS (SELECT CAST(date(ts) AS varchar) AS day, tenant_id, count(*) AS n, count(DISTINCT device_id) AS devices,
                sum(CAST(is_spoofed AS integer)) AS spoofed, checksum(ping_id) AS ids
         FROM {TABLE} WHERE ts < TIMESTAMP '{STREAM_DAY} 00:00:00' GROUP BY 1, 2)
SELECT (SELECT count(*) FROM (SELECT * FROM hive EXCEPT SELECT * FROM ice)) AS only_in_hive,
       (SELECT count(*) FROM (SELECT * FROM ice EXCEPT SELECT * FROM hive)) AS only_in_iceberg,
       (SELECT count(*) FROM hive) AS tenant_days"""
    show(athena.run(sql))


def stream(args) -> None:
    """Append one day the way a streaming writer would: many small commits, each a new snapshot."""
    start = datetime.fromisoformat(f"{STREAM_DAY} 00:00:00")
    batches = 24 * 60 // args.minutes
    t0 = time.perf_counter()
    for i in range(batches):
        lo = start + timedelta(minutes=i * args.minutes)
        hi = lo + timedelta(minutes=args.minutes)
        sql = (f"INSERT INTO {TABLE} SELECT {SELECT} FROM pings_c "
               f"WHERE dt = '{STREAM_DAY}' AND hour = {lo.hour} "
               f"AND ts >= TIMESTAMP '{lo}' AND ts < TIMESTAMP '{hi}'")
        r = athena.run(sql, fetch=False)
        print(f"batch {i + 1:3d}/{batches}  {lo:%H:%M}-{hi:%H:%M}  {r['total_ms']:>6} ms", flush=True)
    print(f"streamed {batches} batches in {time.perf_counter() - t0:.0f}s")


def files(args) -> None:
    # Athena's $files table has no partition column, so use $partitions: one row per partition
    # with its live record_count, file_count and total_size (bytes).
    show(athena.run(f"""SELECT partition, file_count AS files, record_count AS rows,
       round(total_size / 1e6 / file_count, 2) AS avg_mb, round(total_size / 1e9, 2) AS total_gb
FROM "{TABLE}$partitions" ORDER BY file_count DESC"""))


def snapshots(args) -> None:
    show(athena.run(f"""SELECT committed_at, snapshot_id, operation,
       summary['added-data-files'] AS added_files, summary['deleted-data-files'] AS deleted_files,
       summary['total-data-files'] AS total_files
FROM "{TABLE}$snapshots" ORDER BY committed_at DESC LIMIT {args.limit}"""))


def optimize(args) -> None:
    # Athena rewrites small files into ~512 MB targets; it stops at 30 minutes, so rerun until nothing changes.
    show(athena.run(f"OPTIMIZE {TABLE} REWRITE DATA USING BIN_PACK", fetch=False))


def timetravel(args) -> None:
    day = f"ts >= TIMESTAMP '{STREAM_DAY} 00:00:00'"
    now = athena.run(f"SELECT count(*) FROM {TABLE} WHERE {day}")
    then = athena.run(f"SELECT count(*) FROM {TABLE} FOR VERSION AS OF {args.snapshot} WHERE {day}")
    print(f"day {STREAM_DAY}: now {now['rows'][0][0]} rows; at snapshot {args.snapshot}: {then['rows'][0][0]} rows")


def schema(args) -> None:
    before = athena.run(f'SELECT count(*) FROM "{TABLE}$files"')["rows"][0][0]
    for sql in [f"ALTER TABLE {TABLE} ADD COLUMNS (battery_pct int)",
                f"ALTER TABLE {TABLE} CHANGE COLUMN accuracy_m horizontal_accuracy_m float"]:
        r = athena.run(sql, fetch=False)
        print(f"{r['total_ms']:>6} ms  {sql}")
    after = athena.run(f'SELECT count(*) FROM "{TABLE}$files"')["rows"][0][0]
    print(f"data files before {before}, after {after}  (no rewrite: only metadata changed)")
    show(athena.run(f"SELECT device_id, ts, horizontal_accuracy_m, battery_pct FROM {TABLE} "
                    f"WHERE ts >= TIMESTAMP '{STREAM_DAY} 12:00:00' LIMIT 3"))


def vacuum(args) -> None:
    athena.run(f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('vacuum_max_snapshot_age_seconds' = '60', "
               f"'vacuum_min_snapshots_to_keep' = '1')", fetch=False)
    count = lambda: athena.run(f'SELECT count(*) FROM "{TABLE}$snapshots"')["rows"][0][0]
    print(f"snapshots before: {count()}")
    time.sleep(65)  # let the newest snapshot pass the 60 s age limit too, except the one we must keep
    show(athena.run(f"VACUUM {TABLE}", fetch=False))
    print(f"snapshots after: {count()}")


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create")
    c.add_argument("--bucket", required=True)
    sub.add_parser("reconcile")
    s = sub.add_parser("stream")
    s.add_argument("--minutes", type=int, default=15)
    sub.add_parser("files")
    sn = sub.add_parser("snapshots")
    sn.add_argument("--limit", type=int, default=10)
    sub.add_parser("optimize")
    t = sub.add_parser("timetravel")
    t.add_argument("--snapshot", required=True)
    sub.add_parser("schema")
    sub.add_parser("vacuum")
    args = p.parse_args()
    globals()[args.cmd](args)


if __name__ == "__main__":
    main()
