from dataclasses import fields

import numpy as np

from models.devicebatch import DeviceBatch
from services.generator.constants import DAY_MS, HOUR_MS  # noqa: F401  (re-exported for callers)

_ANCHOR_FIELDS = {"anchor_lat", "anchor_lng", "anchor_offsets"}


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
