import numpy as np

from models.devicebatch import read_devices
from models.shardspec import load_plan
from services.generator.constants import DAY_MS
from services.generator.movement import SPEED_MPS, itinerary, positions_at
from services.generator.pings import devices_in_block, ping_count, ping_times
from services.utility.geo import distance_km

spec = load_plan("output/plan/shard_plan.parquet")[3]
devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)
block = devices_in_block(devices, spec.first_block, spec.block_size)
day0 = spec.start_ms


def run(block):
    rng = np.random.default_rng(np.random.SeedSequence(spec.seed, spawn_key=(spec.first_block, 0)))
    out = []
    for i in range(len(block)):
        n = ping_count(rng, int(block.expected_daily_pings[i]))
        ts = ping_times(rng, n, day0)
        wp = itinerary(rng, block, i, day0)
        out.append((ts, wp, positions_at(ts, *wp)))
    return out


first, second = run(block), run(block)
seen = {}
cut_off = []
for i, ((ts, wp, (lat, lng)), (_, wp2, _)) in enumerate(zip(first, second)):
    t, wlat, wlng = wp
    assert all(np.array_equal(x, y) for x, y in zip(wp, wp2)), "itinerary must be deterministic"
    assert t[0] == day0 and t[-1] == day0 + DAY_MS, "waypoints span the day"
    assert np.all(np.diff(t) > 0), "waypoint times strictly increase"
    assert wlat[0] == block.home_lat[i] and wlng[0] == block.home_lng[i], "day starts at home"

    a_lat, a_lng = block.anchors(i)
    for la, ln in zip(wlat, wlng):
        at_home = la == block.home_lat[i] and ln == block.home_lng[i]
        at_anchor = np.any((a_lat == la) & (a_lng == ln))
        assert at_home or at_anchor, "every waypoint is home or one of the device's anchors"

    if len(ts) > 1:  # moving no faster than the fastest mode (no noise yet)
        speed = distance_km(lat[:-1], lng[:-1], lat[1:], lng[1:]) * 1000 / np.maximum(np.diff(ts) / 1000, 1e-3)
        assert speed.max() <= SPEED_MPS["driving"] * 1.01, f"device {i} too fast: {speed.max():.1f} m/s"

    if block.behavior[i] != "stationary" and len(a_lat) > 0:
        away = ~((wlat == block.home_lat[i]) & (wlng == block.home_lng[i]))
        assert away.any(), f"device {i} ({block.behavior[i]}) never left home: {len(t)} waypoints"
        if t[-2] - t[-3] > 0 and wlat[-1] != block.home_lat[i]:
            cut_off.append(block.behavior[i])  # trip still running at midnight

    b = block.behavior[i]
    seen.setdefault(b, []).append(len(t))

print({b: f"{len(v)} devices, waypoints {min(v)}-{max(v)}" for b, v in seen.items()})
print(f"{len(cut_off)} trips still running at midnight: {cut_off}")
print("ok")
