import numpy as np

from services.utility.geo import offset_km

ACCURACY_PROFILES = {          # profile -> (mean_m, sd_m)
    "high":   (5.0, 2.0),
    "medium": (15.0, 5.0),
    "low":    (50.0, 15.0),
}
MIN_ACCURACY_M = 3.0
SIGMA_PER_ACCURACY = 1 / 1.515  # 68% circle radius -> per-axis sigma


def accuracy_m(rng, profile: str, n: int) -> np.ndarray:
    """One reported accuracy (meters) per ping, clipped at MIN_ACCURACY_M."""
    # TODO: look up (mean, sd), draw n normals, clip
    mean, sd = ACCURACY_PROFILES[profile]
    acc_normals = rng.normal(mean, sd, size=n)
    accuracy = np.clip(acc_normals, MIN_ACCURACY_M, None)
    return np.asanyarray(accuracy)

def apply_noise(rng, lat, lng, acc_m):
    """Return reported (lat, lng): true position shifted by Gaussian error sized by acc_m."""
    # TODO: one standard_normal draw of shape (2, n)
    noise = rng.standard_normal(size=(2, len(lat)))
    # TODO: per-ping sigma in km
    sigmas_km = acc_m * SIGMA_PER_ACCURACY / 1000.0
    # TODO: offset_km(lat, lng, east_km, north_km)
    east_km = noise[0] * sigmas_km
    north_km = noise[1] * sigmas_km
    return offset_km(lat, lng, east_km, north_km)