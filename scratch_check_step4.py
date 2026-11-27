import numpy as np

from models.devicebatch import read_devices
from models.shardspec import load_plan
from services.generator.movement import itinerary, positions_at
from services.generator.noise import ACCURACY_PROFILES, MIN_ACCURACY_M, accuracy_m, apply_noise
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
        true_lat, true_lng = positions_at(ts, *wp)
        acc = accuracy_m(rng, str(block.accuracy_profile[i]), n)
        lat, lng = apply_noise(rng, true_lat, true_lng, acc)
        out.append((str(block.accuracy_profile[i]), acc, true_lat, true_lng, lat, lng))
    return out


first, second = run(block), run(block)
by_profile = {p: {"acc": [], "err": []} for p in ACCURACY_PROFILES}
for a, b in zip(first, second):
    assert all(np.array_equal(x, y) for x, y in zip(a[1:], b[1:])), "noise must be deterministic"
    profile, acc, tlat, tlng, lat, lng = a
    assert acc.dtype == np.float64 and lat.dtype == np.float64
    assert len(acc) == len(lat) == len(tlat), "one accuracy and one noisy position per ping"
    assert (acc >= MIN_ACCURACY_M).all(), "accuracy is clipped at the floor"
    err_m = distance_km(tlat, tlng, lat, lng) * 1000
    by_profile[profile]["acc"].append(acc)
    by_profile[profile]["err"].append(err_m)

for profile, d in by_profile.items():
    if not d["acc"]:
        continue
    acc, err = np.concatenate(d["acc"]), np.concatenate(d["err"])
    within = (err <= acc).mean()
    print(f"{profile:6s} pings={len(acc):6d} mean_acc={acc.mean():5.1f}m "
          f"median_err={np.median(err):5.1f}m max_err={err.max():6.1f}m within_acc={within:.2f}")
    assert 0.63 <= within <= 0.73, f"{profile}: ~68% of pings should fall within accuracy_m"
    assert err.max() < 6 * acc.max(), f"{profile}: an error far beyond accuracy means a unit bug"

print("ok")
