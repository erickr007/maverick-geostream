"""Register the layouts in Athena and benchmark the five queries against them.

    python -m lake.bench ddl    --bucket BUCKET                 # create the Hive tables (idempotent)
    python -m lake.bench params --plan ./output/plan            # choose tenant/device/geofence -> lake/params.json
    python -m lake.bench run    --tables pings_a pings_b pings_c pings_d --runs 5
    python -m lake.bench run    --tables pings_files_1mb pings_files_128mb --queries q1_tenant_day q5_fleet_rollup
    python -m lake.bench run    --tables pings_ice --queries q1_tenant_day q3_hour_all_tenants --day 2026-01-07

Results append to results/bench.csv (one row per run) and a p50 summary prints at the end.
"""
from __future__ import annotations

import argparse
import csv
import json
import statistics
import time
from datetime import date, timedelta
from pathlib import Path

from lake import athena
from lake.queries import QUERIES, TABLES, pick_params, render

PARAMS = Path("lake/params.json")
RESULTS = Path("results/bench.csv")
FIRST_DAY, N_DAYS = date(2026, 1, 1), 7
SWEEP_DAY = "2026-01-03"

COLUMNS = """
  ping_id bigint, device_id string, tenant_id string, ts timestamp,
  lat double, lng double, accuracy_m float, speed_mps float,
  platform string, sdk_version string, is_spoofed boolean"""


def _projection(bucket: str, prefix: str, extra: dict[str, str], template: str, days=(FIRST_DAY, N_DAYS)) -> str:
    first, n = days
    props = {
        "projection.enabled": "true",
        "projection.dt.type": "date",
        "projection.dt.format": "yyyy-MM-dd",
        "projection.dt.range": f"{first},{first + timedelta(days=n - 1)}",
        "projection.dt.interval": "1",
        "projection.dt.interval.unit": "DAYS",
        **extra,
        "storage.location.template": f"s3://{bucket}/{prefix}/{template}",
    }
    return ",\n  ".join(f"'{k}' = '{v}'" for k, v in props.items())


def ddl_statements(bucket: str) -> list[str]:
    stmts = []
    dt_only = lambda prefix, days=(FIRST_DAY, N_DAYS): (
        f"PARTITIONED BY (dt string)\nSTORED AS PARQUET\nLOCATION 's3://{bucket}/{prefix}/'\n"
        f"TBLPROPERTIES (\n  {_projection(bucket, prefix, {}, 'dt=${dt}/', days)}\n)")
    for name, prefix in [("pings_a", "layouts/a"), ("pings_b", "layouts/b")]:
        stmts.append(f"CREATE EXTERNAL TABLE IF NOT EXISTS {name} ({COLUMNS})\n{dt_only(prefix)}")
    hour = {"projection.hour.type": "integer", "projection.hour.range": "0,23"}
    stmts.append(
        f"CREATE EXTERNAL TABLE IF NOT EXISTS pings_c ({COLUMNS})\nPARTITIONED BY (dt string, `hour` int)\n"
        f"STORED AS PARQUET\nLOCATION 's3://{bucket}/layouts/c/'\n"
        f"TBLPROPERTIES (\n  {_projection(bucket, 'layouts/c', hour, 'dt=${dt}/hour=${hour}/')}\n)")
    # H3 cells are an open-ended set, so no projection: partitions are registered in Glue by MSCK REPAIR.
    stmts.append(
        f"CREATE EXTERNAL TABLE IF NOT EXISTS pings_d ({COLUMNS})\nPARTITIONED BY (dt string, h3_r4 string)\n"
        f"STORED AS PARQUET\nLOCATION 's3://{bucket}/layouts/d/'")
    stmts.append("MSCK REPAIR TABLE pings_d")
    sweep = (date.fromisoformat(SWEEP_DAY), 1)
    for size in ("1mb", "16mb", "128mb", "512mb"):
        stmts.append(f"CREATE EXTERNAL TABLE IF NOT EXISTS pings_files_{size} ({COLUMNS})\n"
                     f"{dt_only(f'layouts/files_{size}', sweep)}")
    return stmts


def cmd_ddl(args) -> None:
    for sql in ddl_statements(args.bucket):
        first_line = sql.splitlines()[0]
        r = athena.run(sql, fetch=False)
        print(f"ok  {r['total_ms']:>6} ms  {first_line}")


def cmd_params(args) -> None:
    params = pick_params(args.plan)
    PARAMS.write_text(json.dumps(params, indent=2))
    print(json.dumps(params, indent=2))


def cmd_run(args) -> None:
    params = json.loads(PARAMS.read_text())
    if args.day:  # ask the same questions about a different day (e.g. the streamed Iceberg day)
        params["day"] = args.day
    for t in args.tables:  # the file-size sweep tables only hold SWEEP_DAY and partition like layout b
        TABLES.setdefault(t, ("dt",))
    if any(t.startswith("pings_files_") for t in args.tables) and params["day"] != SWEEP_DAY:
        raise SystemExit(f"the file-size tables only hold {SWEEP_DAY}; set day to it in {PARAMS}")
    RESULTS.parent.mkdir(exist_ok=True)
    new_file = not RESULTS.exists()
    rows = []
    with RESULTS.open("a", newline="") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["at", "table", "query", "run", "bytes_scanned", "input_rows", "total_ms", "engine_ms",
                        "planning_ms", "queue_ms", "cost_usd", "result_rows", "query_id"])
        for table in args.tables:
            for q in args.queries:
                sql = render(q, table, params)
                for i in range(args.runs):
                    r = athena.run(sql, max_rows=1000)
                    row = [time.strftime("%Y-%m-%dT%H:%M:%S"), table, q, i, r["bytes_scanned"], r["input_rows"],
                           r["total_ms"], r["engine_ms"], r["planning_ms"], r["queue_ms"], f"{r['cost_usd']:.6f}",
                           len(r["rows"]), r["query_id"]]
                    w.writerow(row)
                    f.flush()
                    rows.append({"table": table, "query": q, **r})
                print(f"{table:18s} {q:22s} done", flush=True)
    summarize(rows)


def summarize(rows: list[dict]) -> None:
    print(f"\n{'table':18s} {'query':22s} {'GB scanned':>11s} {'rows read':>13s} {'p50 ms':>8s} "
          f"{'plan ms':>8s} {'$ / query':>10s}")
    keys = sorted({(r["table"], r["query"]) for r in rows}, key=lambda k: (k[1], k[0]))
    for table, q in keys:
        rs = [r for r in rows if r["table"] == table and r["query"] == q]
        p50 = statistics.median(r["total_ms"] for r in rs)
        plan = statistics.median(r["planning_ms"] or 0 for r in rs)
        gb = rs[0]["bytes_scanned"] / 1e9
        read = rs[0]["input_rows"]
        print(f"{table:18s} {q:22s} {gb:11.3f} {read if read is not None else '?':>13} {p50:8.0f} "
              f"{plan:8.0f} {rs[0]['cost_usd']:10.5f}")


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("ddl")
    d.add_argument("--bucket", required=True)
    pp = sub.add_parser("params")
    pp.add_argument("--plan", default="./output/plan")
    r = sub.add_parser("run")
    r.add_argument("--tables", nargs="+", default=["pings_a", "pings_b", "pings_c", "pings_d"])
    r.add_argument("--queries", nargs="+", default=QUERIES)
    r.add_argument("--runs", type=int, default=5)
    r.add_argument("--day", default=None, help="override the day in lake/params.json")
    args = p.parse_args()
    {"ddl": cmd_ddl, "params": cmd_params, "run": cmd_run}[args.cmd](args)


if __name__ == "__main__":
    main()
