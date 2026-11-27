import numpy as np

from services.utility.geo import offset_km

WINDOW_PINGS = (5, 20)                 # inclusive range of window length
TELEPORT_KM = (500.0, 3000.0)
FIXED_ACCURACY_CHOICES_M = np.array([1.0, 3.0, 5.0, 10.0])


def _window(rng, n: int) -> slice:
    """A contiguous run of WINDOW_PINGS pings that fits inside n."""
    # TODO: draw length, then start; return a slice
    lo, hi = WINDOW_PINGS
    length = int(rng.integers(lo, min(hi, n) + 1))
    start = int(rng.integers(0, n - length + 1))
    return slice(start, start + length)


def tamper(rng, pattern: str, lat, lng, acc_m):
    """Return (lat, lng, acc_m, is_spoofed) as copies; is_spoofed is a bool per ping."""
    n = len(lat)
    # TODO: copy the three arrays; spoofed = np.zeros(n, dtype=bool)
    lat = lat.copy()
    lng = lng.copy()
    acc_m = acc_m.copy()
    spoofed = np.zeros(n, dtype=bool)

    # TODO: "none" -> return unchanged, no draws
    if pattern == "none":
        return lat, lng, acc_m, np.zeros(n, dtype=bool)

    # TODO: "fixed_accuracy" -> one draw picks a value from FIXED_ACCURACY_CHOICES_M,
    #       set every acc_m to it, mark all pings spoofed, return
    if pattern == "fixed_accuracy":
        fixed_acc = rng.choice(FIXED_ACCURACY_CHOICES_M)
        acc_m[:] = fixed_acc
        spoofed = np.ones(n, dtype=bool)

    # TODO: fewer than WINDOW_PINGS[0] pings -> return unchanged, no draws
    if n < WINDOW_PINGS[0]:
        return lat, lng, acc_m, spoofed

    w = _window(rng, n)
    # TODO: "teleport" -> distance, bearing, offset lat[w]/lng[w]
    if pattern == "teleport":
        dist_km = rng.uniform(*TELEPORT_KM)
        bearing = rng.uniform(0, 360)
        lat[w], lng[w] = offset_km(lat[w], lng[w], dist_km * np.sin(np.radians(bearing)),
                                    dist_km * np.cos(np.radians(bearing)))
        spoofed[w] = True
    
    # TODO: "static_while_moving" -> lat[w] = lat[w.start]; lng[w] = lng[w.start]
    if pattern == "static_while_moving":
        lat[w] = lat[w.start]
        lng[w] = lng[w.start]
        spoofed[w] = True
    
    return lat, lng, acc_m, spoofed
    
    # TODO: anything else -> raise ValueError
    raise ValueError(f"Unknown pattern: {pattern}")
