"""The five benchmark queries, written once and rendered for each table's partition columns.

Every query states its time range on `ts`, so all tables answer the same question. Hive tables
also need their partition columns spelled out (dt, hour, h3_r4), because Athena can only prune
Hive partitions it is told about. Iceberg derives them from `ts` (hidden partitioning).
"""
from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import h3
import numpy as np
import pyarrow.parquet as pq

H3_RES = 4

# table name -> the partition columns its directory layout has
TABLES = {
    "pings_a": ("dt",),
    "pings_b": ("dt",),
    "pings_c": ("dt", "hour"),
    "pings_d": ("dt", "h3_r4"),
    "pings_ice": (),
}


def pick_params(plan_dir: str | Path, day: str = "2026-01-03", hour: int = 17) -> dict:
    """Choose one median-sized tenant, one of its devices, and one geofence, deterministically."""
    plan_dir = Path(plan_dir)
    tenants = pq.read_table(plan_dir / "tenants.parquet", columns=["tenant_id", "target_devices"]).to_pandas()
    devices = pq.read_table(plan_dir / "devices.parquet",
                            columns=["device_id", "tenant_id", "behavior", "is_spoofer"]).to_pandas()
    geofences = pq.read_table(plan_dir / "geofences.parquet",
                              columns=["geofence_id", "tenant_id", "center_lat", "center_lng", "radius_m"]).to_pandas()

    ranked = tenants.sort_values(["target_devices", "tenant_id"]).reset_index(drop=True)
    tenant = ranked.loc[len(ranked) // 2, "tenant_id"]                       # a typical small customer
    mine = devices[(devices.tenant_id == tenant) & ~devices.is_spoofer].sort_values("device_id")
    driver = mine[mine.behavior == "driving"]
    device = (driver if len(driver) else mine).iloc[0]["device_id"]          # one busy device
    gf_tenant = ranked.loc[int(len(ranked) * 0.98), "tenant_id"]             # a large non-whale tenant
    gf = _busiest_geofence(plan_dir, geofences[geofences.tenant_id == gf_tenant], gf_tenant)

    half_km = 1.0  # a 2 km x 2 km box around the geofence: "who was near this store?"
    dlat = half_km / 110.574
    dlng = half_km / (111.320 * np.cos(np.radians(gf.center_lat)))
    box = {"lat_min": gf.center_lat - dlat, "lat_max": gf.center_lat + dlat,
           "lng_min": gf.center_lng - dlng, "lng_max": gf.center_lng + dlng}
    # Cells that could hold a ping in the box: sample a grid over it (cells are ~40 km across, the box 2 km).
    cells = sorted({h3.latlng_to_cell(la, ln, H3_RES)
                    for la in np.linspace(box["lat_min"], box["lat_max"], 9)
                    for ln in np.linspace(box["lng_min"], box["lng_max"], 9)})
    return {"day": day, "hour": hour, "tenant": tenant, "device": device, "geofence": gf.geofence_id,
            "geofence_tenant": gf_tenant, "box": {k: round(float(v), 6) for k, v in box.items()}, "h3_cells": cells}


def _busiest_geofence(plan_dir: Path, fences, tenant: str):
    """The tenant's geofence with the most device anchors inside it, so the query finds real visits."""
    anchors = pq.read_table(plan_dir / "devices.parquet", columns=["tenant_id", "anchor_lat", "anchor_lng"],
                            filters=[("tenant_id", "=", tenant)])
    lat = np.concatenate(anchors["anchor_lat"].to_numpy(zero_copy_only=False))
    lng = np.concatenate(anchors["anchor_lng"].to_numpy(zero_copy_only=False))
    best, best_hits = None, -1
    for _, gf in fences.sort_values("geofence_id").iterrows():
        dy = (lat - gf.center_lat) * 110.574
        dx = (lng - gf.center_lng) * 111.320 * np.cos(np.radians(gf.center_lat))
        hits = int((np.hypot(dx, dy) * 1000 <= gf.radius_m).sum())
        if hits > best_hits:
            best, best_hits = gf, hits
    return best


def _day_range(p: dict) -> tuple[str, str]:
    d = date.fromisoformat(p["day"])
    return f"TIMESTAMP '{d} 00:00:00'", f"TIMESTAMP '{d + timedelta(days=1)} 00:00:00'"


def render(query: str, table: str, p: dict) -> str:
    parts = TABLES[table]
    lo, hi = _day_range(p)
    day_pred = f"ts >= {lo} AND ts < {hi}" + (f" AND dt = '{p['day']}'" if "dt" in parts else "")
    h = p["hour"]
    hour_lo, hour_hi = f"TIMESTAMP '{p['day']} {h:02d}:00:00'", f"TIMESTAMP '{p['day']} {h:02d}:59:59.999'"
    b = p["box"]

    if query == "q1_tenant_day":
        return (f"SELECT count(*) AS pings, count(DISTINCT device_id) AS devices FROM {table} "
                f"WHERE {day_pred} AND tenant_id = '{p['tenant']}'")
    if query == "q2_device_trail":
        return (f"SELECT ts, lat, lng, accuracy_m, speed_mps FROM {table} "
                f"WHERE {day_pred} AND device_id = '{p['device']}' ORDER BY ts")
    if query == "q3_hour_all_tenants":
        hour_pred = f"ts BETWEEN {hour_lo} AND {hour_hi}" + (f" AND dt = '{p['day']}'" if "dt" in parts else "")
        hour_pred += f" AND hour = {h}" if "hour" in parts else ""
        return (f"SELECT tenant_id, count(*) AS pings FROM {table} WHERE {hour_pred} "
                f"GROUP BY tenant_id ORDER BY pings DESC LIMIT 20")
    if query == "q4_near_geofence":
        cells = ", ".join(f"'{c}'" for c in p["h3_cells"])
        cell_pred = f" AND h3_r4 IN ({cells})" if "h3_r4" in parts else ""
        return (f"SELECT device_id, count(*) AS pings FROM {table} "
                f"WHERE {day_pred}{cell_pred} AND tenant_id = '{p['geofence_tenant']}' "
                f"AND lat BETWEEN {b['lat_min']} AND {b['lat_max']} AND lng BETWEEN {b['lng_min']} AND {b['lng_max']} "
                f"GROUP BY device_id ORDER BY pings DESC")
    if query == "q5_fleet_rollup":
        return (f"SELECT date(ts) AS day, tenant_id, count(*) AS pings, approx_distinct(device_id) AS devices, "
                f"avg(CAST(is_spoofed AS double)) AS spoof_share FROM {table} GROUP BY 1, 2")
    raise ValueError(query)


QUERIES = ["q1_tenant_day", "q2_device_trail", "q3_hour_all_tenants", "q4_near_geofence", "q5_fleet_rollup"]

if __name__ == "__main__":
    import sys
    params = pick_params(sys.argv[1] if len(sys.argv) > 1 else "./output/plan")
    print(json.dumps(params, indent=2))
    for q in QUERIES:
        print(f"\n-- {q} on pings_d\n{render(q, 'pings_d', params)}")
