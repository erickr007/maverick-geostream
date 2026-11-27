import numpy as np

from models.devicebatch import read_devices
from models.shardspec import load_plan
from services.generator.movement import itinerary, positions_at
from services.generator.noise import accuracy_m, apply_noise
from services.generator.pings import devices_in_block, ping_count, ping_times
from services.generator.spoof import TELEPORT_KM, WINDOW_PINGS, tamper
from services.utility.geo import distance_km


def run_block(spec, block_id):
    devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)
    block = devices_in_block(devices, block_id, spec.block_size)
    rng = np.random.default_rng(np.random.SeedSequence(spec.seed, spawn_key=(block_id, 0)))
    out = []
    for i in range(len(block)):
        n = ping_count(rng, int(block.expected_daily_pings[i]))
        ts = ping_times(rng, n, spec.start_ms)
        wp = itinerary(rng, block, i, spec.start_ms)
        true_lat, true_lng = positions_at(ts, *wp)
        acc = accuracy_m(rng, str(block.accuracy_profile[i]), n)
        lat, lng = apply_noise(rng, true_lat, true_lng, acc)
        pattern = str(block.spoof_pattern[i])
        out.append((pattern, bool(block.is_spoofer[i]), lat, lng, acc,
                    *tamper(rng, pattern, lat, lng, acc)))
    return out


def contiguous(mask):
    idx = np.flatnonzero(mask)
    return len(idx) > 0 and (np.diff(idx) == 1).all()


counts = {"none": 0, "teleport": 0, "static_while_moving": 0, "fixed_accuracy": 0}
for spec in load_plan("output/plan/shard_plan.parquet"):
    devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)
    for block_id in range(spec.first_block, spec.last_block + 1):
        rows = devices.rows_for_block(block_id, spec.block_size)
        if not devices.is_spoofer[rows].any():
            continue                                   # only blocks with a spoofer
        first, second = run_block(spec, block_id), run_block(spec, block_id)
        for a, b in zip(first, second):
            assert all(np.array_equal(x, y) for x, y in zip(a[2:], b[2:])), "tampering must be deterministic"
            pattern, is_spoofer, lat0, lng0, acc0, lat, lng, acc, spoofed = a
            counts[pattern] += 1
            assert spoofed.dtype == bool and len(spoofed) == len(lat0)
            assert (pattern != "none") == is_spoofer, "only spoofers get a pattern"
            clean = ~spoofed
            if pattern != "fixed_accuracy":
                assert np.array_equal(lat[clean], lat0[clean]) and np.array_equal(lng[clean], lng0[clean]), \
                    "pings outside the window must be untouched"
                assert np.array_equal(acc, acc0), "only fixed_accuracy changes accuracy"
            if pattern == "none":
                assert not spoofed.any()
            elif pattern == "fixed_accuracy":
                assert spoofed.all() and len(np.unique(acc)) == 1, "one constant accuracy all day"
                assert np.array_equal(lat, lat0), "fixed_accuracy leaves positions alone"
            elif len(lat0) >= WINDOW_PINGS[0]:
                assert contiguous(spoofed), "window must be one contiguous run"
                assert WINDOW_PINGS[0] <= spoofed.sum() <= WINDOW_PINGS[1]
                if pattern == "teleport":
                    jump = distance_km(lat0[spoofed], lng0[spoofed], lat[spoofed], lng[spoofed])
                    assert (jump >= TELEPORT_KM[0] * 0.95).all(), "teleport must jump hundreds of km"
                else:
                    assert len(np.unique(lat[spoofed])) == 1 and len(np.unique(lng[spoofed])) == 1, \
                        "static window repeats one exact coordinate"

print({k: v for k, v in counts.items()})
assert all(counts[p] > 0 for p in ("teleport", "static_while_moving", "fixed_accuracy")), "every pattern exercised"
print("ok")
