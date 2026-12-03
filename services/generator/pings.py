from dataclasses import fields

import numpy as np
import pyarrow as pa

from models.devicebatch import DeviceBatch
from services.generator.movement import *
from services.generator.noise import *
from services.generator.spoof import *
from services.generator.schema import PING_SCHEMA
from services.generator.constants import DAY_MS, HOUR_MS  # noqa: F401  (re-exported for callers)
from services.utility.geo import distance_km

_ANCHOR_FIELDS = {"anchor_lat", "anchor_lng", "anchor_offsets"}
DAY_BITS, SEQ_BITS = 12, 20

def ping_ids(device_idx: int, day: int, n: int) -> np.ndarray:
    """Ping IDs for n pings from one device on one day, strictly increasing."""
    if n >= 2**SEQ_BITS or day >= 2**DAY_BITS:
        raise ValueError(f"ping_id overflow: n={n} (max {2**SEQ_BITS - 1}), day={day} (max {2**DAY_BITS - 1})")
    return (np.int64(device_idx) << (DAY_BITS + SEQ_BITS)) | (np.int64(day) << SEQ_BITS) | np.arange(n, dtype=np.int64)

def reported_speed_mps(ts, true_lat, true_lng, spoofed) -> np.ndarray:
    """Phone-reported speed per ping, from the true track; 0 on the first ping and on spoofed pings."""
    speed = np.zeros(len(ts))
    if len(ts) > 1:
        d_m = distance_km(true_lat[:-1], true_lng[:-1], true_lat[1:], true_lng[1:]) * 1000
        dt_s = np.diff(ts) / 1000
        speed[1:] = np.divide(d_m, dt_s, out=np.zeros_like(d_m), where=dt_s > 0)
    speed[spoofed] = 0.0
    return speed


def devices_in_block(devices: DeviceBatch, block_id: int, block_size: int) -> DeviceBatch:
    """Return the subset of a shard's devices that belong to one block."""
    rows = devices.rows_for_block(block_id, block_size)

    # Slice every per-device field (everything not in _ANCHOR_FIELDS).
    per_device_fields = {
        f.name: getattr(devices, f.name)[rows] for f in fields(devices) if f.name not in _ANCHOR_FIELDS
    }

    # Find where this block's anchors start and end in the flat arrays.
    raw_offsets = devices.anchor_offsets[rows.start:rows.stop + 1]
    anchor_start = int(raw_offsets[0])
    anchor_end = int(raw_offsets[-1])

    # Build the block's anchor arrays and rebased offsets.
    anchor_lat = devices.anchor_lat[anchor_start:anchor_end]
    anchor_lng = devices.anchor_lng[anchor_start:anchor_end]
    block_anchor_offsets = (raw_offsets - anchor_start).astype(np.int64)

    return DeviceBatch(
        **per_device_fields,
        anchor_lat=anchor_lat,
        anchor_lng=anchor_lng,
        anchor_offsets=block_anchor_offsets,
    )


def ping_count(rng: np.random.Generator, expected_daily_pings: int) -> int:
    """How many pings this device sends today: Poisson around its expected rate."""
    return int(rng.poisson(expected_daily_pings))


def ping_times(rng: np.random.Generator, n: int, day_start_ms: int) -> np.ndarray:
    """Sorted int64 epoch-ms timestamps for n pings within one simulated day."""
    offsets = np.sort(rng.integers(0, DAY_MS, size=n))
    return day_start_ms + offsets

def generate_block_day(devices, block_id, block_size, day, seed, start_ms) -> pa.Table:
    block = devices_in_block(devices, block_id, block_size)
    rng = np.random.default_rng(np.random.SeedSequence(seed, spawn_key=(block_id, day)))
    day_start_ms = start_ms + day * DAY_MS

    ping_id_parts, ts_parts, lat_parts, lng_parts = [], [], [], []
    acc_parts, speed_parts, spoofed_parts = [], [], []
    counts = []

    for i in range(len(block)):
        n = ping_count(rng, int(block.expected_daily_pings[i]))
        ts = ping_times(rng, n, day_start_ms)
        wp_times, wp_lats, wp_lngs = itinerary(rng, block, i, day_start_ms)
        true_lat, true_lng = positions_at(ts, wp_times, wp_lats, wp_lngs)
        acc = accuracy_m(rng, str(block.accuracy_profile[i]), n)
        lat, lng = apply_noise(rng, true_lat, true_lng, acc)
        lat, lng, acc, spoofed = tamper(rng, str(block.spoof_pattern[i]), lat, lng, acc)
        speed = reported_speed_mps(ts, true_lat, true_lng, spoofed)

        ping_id_parts.append(ping_ids(int(block.device_idx[i]), day, n))
        ts_parts.append(ts)
        lat_parts.append(lat)
        lng_parts.append(lng)
        acc_parts.append(acc)
        speed_parts.append(speed)
        spoofed_parts.append(spoofed)
        counts.append(n)

    counts = np.asarray(counts, dtype=np.int64)
    return pa.table({
        "ping_id":     np.concatenate(ping_id_parts),
        "device_id":   np.repeat(block.device_id, counts),
        "tenant_id":   np.repeat(block.tenant_id, counts),
        "ts":          np.concatenate(ts_parts),
        "lat":         np.concatenate(lat_parts),
        "lng":         np.concatenate(lng_parts),
        "accuracy_m":  np.concatenate(acc_parts).astype(np.float32),
        "speed_mps":   np.concatenate(speed_parts).astype(np.float32),
        "platform":    np.repeat(block.platform, counts),
        "sdk_version": np.repeat(block.sdk_version, counts),
        "is_spoofed":  np.concatenate(spoofed_parts).astype(bool),
    }, schema=PING_SCHEMA)