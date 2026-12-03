import time

import numpy as np
import pyarrow.compute as pc

from models.devicebatch import read_devices
from models.shardspec import load_plan
from services.generator.constants import DAY_MS
from services.generator.movement import SPEED_MPS
from services.generator.pings import generate_block_day
from services.generator.schema import PING_SCHEMA

specs = load_plan("output/plan/shard_plan.parquet")
total_rows, total_s, spoofed_rows = 0, 0.0, 0
for spec in specs[:3]:
    devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)
    for block_id in range(spec.first_block, spec.last_block + 1):
        t0 = time.perf_counter()
        table = generate_block_day(devices, block_id, spec.block_size, 0, spec.seed, spec.start_ms)
        total_s += time.perf_counter() - t0
        again = generate_block_day(devices, block_id, spec.block_size, 0, spec.seed, spec.start_ms)
        total_rows += table.num_rows

        assert table.schema.equals(PING_SCHEMA), f"schema mismatch:\n{table.schema}"
        assert table.equals(again), "generate_block_day must be deterministic"

        rows = devices.rows_for_block(block_id, spec.block_size)
        assert set(table["device_id"].to_pylist()) <= set(devices.device_id[rows]), "only this block's devices"

        ids = table["ping_id"].to_numpy()
        assert len(np.unique(ids)) == len(ids), "ping_id must be unique"
        device_idx = np.array([int(d[2:]) for d in table["device_id"].to_pylist()])
        assert ((ids >> 32) == device_idx).all(), "ping_id encodes device_idx"
        assert ((ids >> 20) & 0xFFF == 0).all(), "ping_id encodes day 0"

        ts = table["ts"].cast("int64").to_numpy()
        assert ((ts >= spec.start_ms) & (ts < spec.start_ms + DAY_MS)).all(), "pings stay inside the day"
        dev = table["device_id"].to_numpy(zero_copy_only=False)
        same = dev[1:] == dev[:-1]
        assert (dev[1:] >= dev[:-1]).all(), "rows grouped by device in device order"
        assert (ts[1:][same] >= ts[:-1][same]).all(), "time-ordered within each device"

        spoofed = table["is_spoofed"].to_numpy(zero_copy_only=False)
        speed = table["speed_mps"].to_numpy()
        spoofer_ids = set(devices.device_id[rows][devices.is_spoofer[rows]])
        assert set(dev[spoofed]) <= spoofer_ids, "only spoofers have spoofed pings"
        assert (speed[spoofed] == 0).all(), "mock-location apps report speed 0"
        assert (speed[~spoofed] <= max(SPEED_MPS.values()) * 1.01).all(), "reported speed comes from the true track"
        assert (speed >= 0).all()
        spoofed_rows += int(spoofed.sum())

rate = total_rows / total_s
print(f"rows={total_rows:,} spoofed_rows={spoofed_rows} rows/s={rate:,.0f} "
      f"(1B rows ≈ {1e9 / rate / 3600:.1f} core-hours)")
print("ok")
