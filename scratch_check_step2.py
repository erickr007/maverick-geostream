import numpy as np

from services.generator.pings import DAY_MS, ping_count, ping_times

DAY0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z


def block_rng(seed, block_id, day):
    return np.random.default_rng(np.random.SeedSequence(seed, spawn_key=(block_id, day)))


def simulate(seed, block_id, day, rates):
    rng = block_rng(seed, block_id, day)
    out = []
    for rate in rates:                       # devices in ID order, sharing one generator
        n = ping_count(rng, rate)
        out.append(ping_times(rng, n, DAY0 + day * DAY_MS))
    return out


rates = [50, 300, 1500, 50, 300]
a = simulate(42, 7, 0, rates)
b = simulate(42, 7, 0, rates)
c = simulate(42, 8, 0, rates)                # different block
d = simulate(42, 7, 1, rates)                # different day

assert all(np.array_equal(x, y) for x, y in zip(a, b)), "same seed/block/day must repeat"
assert not np.array_equal(a[1], c[1]), "different block must differ"
assert not np.array_equal(a[0], a[3]), "two devices with the same rate must differ"
for ts in a:
    assert ts.dtype == np.int64, "timestamps must be int64"
    assert np.all(np.diff(ts) >= 0), "timestamps must be sorted"
    assert ts.min() >= DAY0 and ts.max() < DAY0 + DAY_MS, "timestamps must fall inside the day"
assert d[1].min() >= DAY0 + DAY_MS, "day 1 starts a day later"

rng = np.random.default_rng(1)
sample = [ping_count(rng, 300) for _ in range(10_000)]
print("counts for rates", rates, "->", [len(x) for x in a])
print(f"rate 300 over 10k draws: mean {np.mean(sample):.1f}, std {np.std(sample):.1f} (expect ~300, ~17)")
print("ok")