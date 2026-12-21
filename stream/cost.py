"""Monthly cost of the ingest stream: Kinesis (provisioned, on-demand) vs MSK (provisioned, serverless).

    python -m stream.cost                                     # defaults: 1B pings/day, 50k/s peak, 3x headroom
    python -m stream.cost --run results/stream/<run>          # take bytes per ping from a measured run
    python -m stream.cost --pack 1 --pack 10 --headroom 3     # compare record packing

Prices are us-east-1 list prices as of Dec 2026 (aws.amazon.com/kinesis/data-streams/pricing,
aws.amazon.com/msk/pricing). Data transfer between AZs (producers to MSK brokers) is not modelled; Kinesis
has none. Writes results/stream/cost.csv.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path

HOURS = 730
KDS = {"shard_hour": 0.015, "put_unit_per_m": 0.014, "put_unit_bytes": 25 * 1024, "ext_retention_shard_hour": 0.020,
       "od_stream_hour": 0.040, "od_in_gb": 0.08, "od_out_gb": 0.040, "od_round_bytes": 1024,
       "shard_mb_s": 1.0, "shard_records_s": 1000}
MSK = {"m7g.large_hour": 0.204, "storage_gb_month": 0.10, "sl_cluster_hour": 0.75, "sl_partition_hour": 0.0015,
       "sl_in_gb": 0.10, "sl_out_gb": 0.05, "replication": 3}
GB = 1024 ** 3


def model(daily_pings, peak_pps, headroom, ping_bytes, pack, consumers, retention_h, brokers, partitions):
    rec_bytes = ping_bytes * pack + 40                     # + partition key and newline overhead
    recs_month = daily_pings * 30.4 / pack
    gb_month = daily_pings * 30.4 * ping_bytes / GB
    design_pps = peak_pps * headroom
    shards_bytes = math.ceil(design_pps * ping_bytes / 1e6 / KDS["shard_mb_s"])
    shards_recs = math.ceil(design_pps / pack / KDS["shard_records_s"])
    shards = max(shards_bytes, shards_recs, 1)
    put_units = recs_month * math.ceil(rec_bytes / KDS["put_unit_bytes"])
    ext = (KDS["ext_retention_shard_hour"] * shards * HOURS) if retention_h > 24 else 0.0
    rows = []
    rows.append({"option": "Kinesis provisioned", "pack": pack, "capacity": f"{shards} shards "
                 f"(bytes need {shards_bytes}, records need {shards_recs})",
                 "monthly_usd": round(shards * KDS["shard_hour"] * HOURS + put_units / 1e6 * KDS["put_unit_per_m"] + ext),
                 "notes": f"{put_units / 1e9:.1f}B PUT units; reads free; {'7-day retention' if ext else '24 h retention'}"})
    od_in_gb = recs_month * math.ceil(rec_bytes / KDS["od_round_bytes"]) * KDS["od_round_bytes"] / GB
    rows.append({"option": "Kinesis on-demand", "pack": pack, "capacity": "auto",
                 "monthly_usd": round(KDS["od_stream_hour"] * HOURS + od_in_gb * KDS["od_in_gb"]
                                      + gb_month * KDS["od_out_gb"] * consumers),
                 "notes": f"{od_in_gb:,.0f} GB billed in (records rounded to 1 KB) vs {gb_month:,.0f} GB actual"})
    storage_gb = daily_pings * ping_bytes / GB * (retention_h / 24) * MSK["replication"]
    rows.append({"option": "MSK provisioned", "pack": pack, "capacity": f"{brokers} x m7g.large",
                 "monthly_usd": round(brokers * MSK["m7g.large_hour"] * HOURS + storage_gb * MSK["storage_gb_month"]),
                 "notes": f"{storage_gb:,.0f} GB storage (x3 replicas); check broker throughput; plus cross-AZ transfer"})
    rows.append({"option": "MSK Serverless", "pack": pack, "capacity": f"{partitions} partitions",
                 "monthly_usd": round(MSK["sl_cluster_hour"] * HOURS + partitions * MSK["sl_partition_hour"] * HOURS
                                      + gb_month * MSK["sl_in_gb"] + gb_month * MSK["sl_out_gb"] * consumers
                                      + daily_pings * ping_bytes / GB * (retention_h / 24) * MSK["storage_gb_month"]),
                 "notes": f"{gb_month:,.0f} GB in, {consumers} consumer(s)"})
    return rows


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run", help="results/stream/<run> to read the measured bytes per ping from")
    p.add_argument("--daily-pings", type=float, default=1e9)
    p.add_argument("--peak", type=float, default=50_000, help="peak pings per second")
    p.add_argument("--headroom", type=float, default=3.0)
    p.add_argument("--ping-bytes", type=float, default=260)
    p.add_argument("--pack", type=int, action="append")
    p.add_argument("--consumers", type=int, default=1)
    p.add_argument("--retention-h", type=float, default=24)
    p.add_argument("--brokers", type=int, default=3)
    p.add_argument("--partitions", type=int, default=64)
    a = p.parse_args(argv)
    ping_bytes = a.ping_bytes
    if a.run:
        s = json.loads((Path(a.run) / "summary.json").read_text())
        ping_bytes = s["avg_ping_bytes"]
    rows = []
    for pack in a.pack or [1, 10]:
        rows += model(a.daily_pings, a.peak, a.headroom, ping_bytes, pack, a.consumers, a.retention_h,
                      a.brokers, a.partitions)
    out = Path("results/stream/cost.csv")
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"{a.daily_pings / 1e9:g}B pings/day, peak {a.peak:,.0f}/s x{a.headroom:g} headroom, {ping_bytes:.0f} B/ping")
    for r in rows:
        print(f"{r['option']:<22} pack {r['pack']:>2}  ${r['monthly_usd']:>7,}/mo  {r['capacity']:<42} {r['notes']}")


if __name__ == "__main__":
    main()
