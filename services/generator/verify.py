"""`verify`: prove the generated dataset is complete, intact, and realistic.

Reads one Parquet file at a time (bounded memory at any scale) and checks:

  integrity      every shard-day file exists, no leftover .tmp, schema == PING_SCHEMA,
                 bytes match the run manifest's sha256, ping_id unique
  volume         total pings within 2% of the plan's expected total
  whale          the whale tenant's share of pings is near whale_share
  long tail      the non-whale tenants are heavily skewed (top 10% hold a large share)
  spoof rate     share of devices that spoof matches spoofer_rate (binomial tolerance);
                 only plan-marked spoofers have spoofed pings
  speeds         implied speed between consecutive *reported* positions: teleport
                 spoofers show impossible speeds, honest devices never do
  geofences      some devices enter (cross into) one of their tenant's geofences each day
  determinism    with --compare, the two datasets have identical checksums
"""
from __future__ import annotations

import json
import math
import os
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from services.generator.constants import DAY_MS
from services.generator.runner import dataset_checksum, load_specs
from services.generator.schema import PING_SCHEMA
from services.generator.shard import file_sha256, partition_path
from services.utility.geo import distance_km

IMPOSSIBLE_MPS = 100.0       # 360 km/h: no phone on the ground moves this fast
ACCURACY_MARGIN = 5.0        # forgive up to 5x each ping's reported accuracy before calling it a jump
MIN_DT_S = 1.0               # treat sub-second gaps as 1 s so jitter between near-simultaneous pings is not "speed"
GRID_DEG = 0.01              # geofence lookup cell (~1.1 km); must exceed the largest geofence diameter
WHALE_TOLERANCE = 0.05
VOLUME_TOLERANCE = 0.02
TAIL_TOP_SHARE_MIN = 0.30    # top 10% of non-whale tenants must hold at least this share of their pings
GLOBAL_UNIQUE_MAX_ROWS = 50_000_000


def _check(ok: bool, **details) -> dict:
    return {"ok": bool(ok), **details}


def _implied_speed_flags(df: pd.DataFrame) -> pd.Series:
    """Per device: did any consecutive pair of reported positions imply an impossible speed?"""
    lat, lng = df["lat"].to_numpy(), df["lng"].to_numpy()
    ts = df["ts"].to_numpy(dtype="datetime64[ms]").astype(np.int64)
    acc = df["accuracy_m"].to_numpy(dtype=np.float64)
    dev = df["device_id"].to_numpy()
    same = dev[1:] == dev[:-1]
    d_m = distance_km(lat[:-1], lng[:-1], lat[1:], lng[1:]) * 1000
    excess_m = np.maximum(d_m - ACCURACY_MARGIN * (acc[:-1] + acc[1:]), 0)
    dt_s = np.maximum(np.diff(ts) / 1000, MIN_DT_S)
    jump = same & (excess_m / dt_s > IMPOSSIBLE_MPS)
    flagged = pd.Series(np.concatenate(([False], jump)), index=df.index)
    return flagged.groupby(df["device_id"]).any()


def _geofence_cells(geofences: pd.DataFrame) -> pd.DataFrame:
    """Register each geofence in the 3x3 grid cells around its center so any ping that could be
    inside it shares a cell key with it (a tiny spatial index: join on cell, then measure)."""
    g = geofences[["geofence_id", "tenant_id", "center_lat", "center_lng", "radius_m"]].copy()
    g["cy"] = np.floor(g["center_lat"] / GRID_DEG).astype(np.int64)
    g["cx"] = np.floor(g["center_lng"] / GRID_DEG).astype(np.int64)
    parts = []
    for dy in (-1, 0, 1):
        for dx in (-1, 0, 1):
            part = g.copy()
            part["cy"] += dy
            part["cx"] += dx
            parts.append(part)
    return pd.concat(parts, ignore_index=True)


def _geofence_entries(df: pd.DataFrame, gcells: pd.DataFrame) -> set[str]:
    """Devices that have pings both inside and outside one of their tenant's geofences."""
    p = df[["device_id", "tenant_id", "lat", "lng"]].copy()
    p["cy"] = np.floor(p["lat"] / GRID_DEG).astype(np.int64)
    p["cx"] = np.floor(p["lng"] / GRID_DEG).astype(np.int64)
    cand = p.merge(gcells, on=["tenant_id", "cy", "cx"])
    if cand.empty:
        return set()
    inside = distance_km(cand["lat"].to_numpy(), cand["lng"].to_numpy(),
                         cand["center_lat"].to_numpy(), cand["center_lng"].to_numpy()) * 1000 <= cand["radius_m"]
    hits = cand[inside].groupby(["device_id", "geofence_id"]).size().rename("inside").reset_index()
    totals = p.groupby("device_id").size().rename("total")
    hits = hits.join(totals, on="device_id")
    return set(hits.loc[(hits["inside"] > 0) & (hits["inside"] < hits["total"]), "device_id"])


def run_verify(out_dir: str | Path, compare: str | Path | None = None) -> dict:
    out = Path(out_dir)
    plan_dir = out / "plan"
    summary = json.loads((plan_dir / "plan_summary.json").read_text())
    cfg = summary["config"]
    manifest_path = out / "run_manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
    manifest_sha = {f["path"]: f["sha256"] for f in manifest["files"]} if manifest else {}

    specs = load_specs(out)
    tenants = pq.read_table(plan_dir / "tenants.parquet", columns=["tenant_id", "is_whale"]).to_pandas()
    devices = pq.read_table(plan_dir / "devices.parquet",
                            columns=["device_id", "is_spoofer", "spoof_pattern"]).to_pandas().set_index("device_id")
    gcells = _geofence_cells(pq.read_table(plan_dir / "geofences.parquet").to_pandas())
    whale_id = tenants.loc[tenants["is_whale"], "tenant_id"].iloc[0]

    checks: dict[str, dict] = {}
    missing, schema_bad, sha_bad, dup_in_file = [], [], [], []
    stray_tmp = [str(p.relative_to(out)) for p in (out / "pings").rglob("*.tmp")]
    tenant_pings: Counter = Counter()
    devices_with_spoofed_pings: set[str] = set()
    flagged_devices: set[str] = set()
    entries_by_day: dict[str, set[str]] = defaultdict(set)
    active_by_day: dict[str, int] = defaultdict(int)
    all_ids = []
    total_rows = 0

    for spec in specs:
        for day in range(spec.n_days):
            path = partition_path(spec.out_dir, spec.shard_id, spec.start_ms + day * DAY_MS)
            rel = os.path.relpath(path, spec.out_dir)
            if not os.path.exists(path):
                missing.append(rel)
                continue
            if manifest_sha and manifest_sha.get(rel) != file_sha256(path):
                sha_bad.append(rel)
            table = pq.read_table(path)
            if not table.schema.equals(PING_SCHEMA, check_metadata=False):
                schema_bad.append(rel)
                continue
            total_rows += table.num_rows
            ids = table["ping_id"].to_numpy()
            if len(np.unique(ids)) != len(ids):
                dup_in_file.append(rel)
            if summary["expected_total_pings"] <= GLOBAL_UNIQUE_MAX_ROWS:
                all_ids.append(ids)

            df = table.select(["device_id", "tenant_id", "ts", "lat", "lng", "accuracy_m", "is_spoofed"]).to_pandas()
            tenant_pings.update(df["tenant_id"].value_counts().to_dict())
            devices_with_spoofed_pings |= set(df.loc[df["is_spoofed"], "device_id"].unique())
            flags = _implied_speed_flags(df)
            flagged_devices |= set(flags[flags].index)
            date = rel.split(os.sep)[0].removeprefix("date=")
            entries_by_day[date] |= _geofence_entries(df, gcells)
            active_by_day[date] += df["device_id"].nunique()

    expected_files = sum(s.n_days for s in specs)
    checks["files"] = _check(not missing and not schema_bad and not stray_tmp,
                             expected=expected_files, missing=missing[:10], schema_mismatch=schema_bad[:10],
                             stray_tmp=stray_tmp[:10])
    checks["manifest_sha256"] = _check(manifest is not None and not sha_bad,
                                       manifest_found=manifest is not None, mismatched=sha_bad[:10])
    unique_global = None
    if all_ids:
        ids = np.concatenate(all_ids)
        unique_global = len(np.unique(ids)) == len(ids)
    checks["ping_id_unique"] = _check(not dup_in_file and unique_global is not False,
                                      files_with_duplicates=dup_in_file[:10],
                                      global_check=unique_global if unique_global is not None else "skipped (too large)")

    expected_total = summary["expected_total_pings"]
    volume_err = total_rows / expected_total - 1
    checks["volume"] = _check(abs(volume_err) <= VOLUME_TOLERANCE, rows=total_rows, expected=expected_total,
                              error=round(volume_err, 4))

    whale_share = tenant_pings[whale_id] / total_rows if total_rows else 0.0
    checks["whale_share"] = _check(abs(whale_share - cfg["whale_share"]) <= WHALE_TOLERANCE,
                                   tenant_id=whale_id, share=round(whale_share, 4), target=cfg["whale_share"])

    tail = np.sort(np.array([c for t, c in tenant_pings.items() if t != whale_id]))[::-1]
    top_n = max(1, math.ceil(len(tail) * 0.10))
    top_share = tail[:top_n].sum() / tail.sum() if tail.size else 0.0
    checks["long_tail"] = _check(top_share >= TAIL_TOP_SHARE_MIN and np.median(tail) < tail.mean(),
                                 tenants_with_pings=int(tail.size), top_10pct_share=round(float(top_share), 4),
                                 largest=int(tail[0]) if tail.size else 0, median=float(np.median(tail)) if tail.size else 0)

    n_dev = len(devices)
    p = float(cfg["spoofer_rate"])
    spoof_rate = float(devices["is_spoofer"].mean())
    tol = max(0.002, 4 * math.sqrt(p * (1 - p) / n_dev))
    labelled_outside = sorted(devices_with_spoofed_pings - set(devices.index[devices["is_spoofer"]]))
    checks["spoof_rate"] = _check(abs(spoof_rate - p) <= tol and not labelled_outside,
                                  rate=round(spoof_rate, 4), target=p, tolerance=round(tol, 4),
                                  pattern_mix=devices.loc[devices["is_spoofer"], "spoof_pattern"].value_counts().to_dict(),
                                  spoofed_pings_on_non_spoofers=labelled_outside[:10])

    patterns = devices["spoof_pattern"]
    flagged_by_pattern = Counter(patterns.loc[sorted(flagged_devices)])
    teleporters = int((patterns == "teleport").sum())
    teleport_caught = flagged_by_pattern.get("teleport", 0) / teleporters if teleporters else 1.0
    checks["impossible_speeds"] = _check(flagged_by_pattern.get("none", 0) == 0 and teleport_caught >= 0.9,
                                         threshold_mps=IMPOSSIBLE_MPS, flagged_by_pattern=dict(flagged_by_pattern),
                                         teleport_devices=teleporters, teleport_caught=round(teleport_caught, 3))

    per_day = {d: {"devices_entering": len(e), "active_devices": active_by_day[d],
                   "share": round(len(e) / active_by_day[d], 4) if active_by_day[d] else 0.0}
               for d, e in sorted(entries_by_day.items())}
    checks["geofence_crossings"] = _check(bool(per_day) and all(v["devices_entering"] > 0 for v in per_day.values()),
                                          per_day=per_day)

    if compare is not None:
        other = json.loads((Path(compare) / "run_manifest.json").read_text())
        mine = dataset_checksum(manifest["files"]) if manifest else None
        theirs = dataset_checksum(other["files"])
        checks["compare"] = _check(True, identical=mine == theirs, this_checksum=mine, other_checksum=theirs,
                                   this_seed=summary["seed"], other_seed=other["seed"])

    return {
        "ok": all(c["ok"] for c in checks.values()),
        "out": str(out),
        "seed": summary["seed"],
        "rows": total_rows,
        "checksum": dataset_checksum(manifest["files"]) if manifest else None,
        "checks": checks,
    }
