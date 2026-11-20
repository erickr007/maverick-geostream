import numpy as np

from models.devicebatch import read_devices
from models.shardspec import load_plan
from services.generator.pings import devices_in_block

specs = load_plan("output/plan/shard_plan.parquet")
spec = specs[3]
devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)

total = 0
for block_id in range(spec.first_block, spec.last_block + 1):
    block = devices_in_block(devices, block_id, spec.block_size)
    total += len(block)

    # every device in the block really belongs to it
    assert (block.device_idx // spec.block_size == block_id).all()

    # anchors survived slicing: compare one device to the full batch
    i = len(block) - 1
    pos = int(np.searchsorted(devices.device_idx, block.device_idx[i]))
    a_lat, a_lng = block.anchors(i)
    b_lat, b_lng = devices.anchors(pos)
    assert np.array_equal(a_lat, b_lat) and np.array_equal(a_lng, b_lng)
    assert block.anchor_offsets[0] == 0

assert total == len(devices)
print(f"ok: {spec.last_block - spec.first_block + 1} blocks, {total} devices")