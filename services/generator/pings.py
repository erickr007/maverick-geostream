from dataclasses import fields

import numpy as np

from models.devicebatch import DeviceBatch

DAY_MS = 86_400_000
_ANCHOR_FIELDS = {"anchor_lat", "anchor_lng", "anchor_offsets"}


def devices_in_block(devices: DeviceBatch, block_id: int, block_size: int) -> DeviceBatch:
    """Return the subset of a shard's devices that belong to one block."""
    rows = devices.rows_for_block(block_id, block_size)

    # 1. Slice every per-device field (everything not in _ANCHOR_FIELDS).
    #    Hint: loop over fields(devices) and use getattr(devices, f.name)[rows].
    per_device_fields = {
        f.name: getattr(devices, f.name)[rows] for f in fields(devices) if f.name not in _ANCHOR_FIELDS
    }

    # 2. Find where this block's anchors start and end in the flat arrays.
    raw_offsets = devices.anchor_offsets[rows.start:rows.stop + 1]

    anchor_start = int(raw_offsets[0])
    anchor_end = int(raw_offsets[-1])

    # 3. Build the block's anchor arrays and rebased offsets.
    anchor_lat = devices.anchor_lat[anchor_start:anchor_end]
    anchor_lng = devices.anchor_lng[anchor_start:anchor_end]
    block_anchor_offsets = (raw_offsets - anchor_start).astype(np.int64)

    # 4. Return DeviceBatch(**per_device_fields, anchor_lat=..., anchor_lng=..., anchor_offsets=...)
    return DeviceBatch(
        **per_device_fields,
        anchor_lat=anchor_lat,
        anchor_lng=anchor_lng,
        anchor_offsets=block_anchor_offsets,
    )