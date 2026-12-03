"""Pure geometry helpers: no knowledge of devices or pings."""
import numpy as np

KM_PER_DEG_LAT = 110.574
KM_PER_DEG_LNG_EQUATOR = 111.320


def offset_km(lat, lng, dx_km, dy_km):
    """Shift points east by dx_km and north by dy_km."""
    new_lat = lat + dy_km / KM_PER_DEG_LAT
    new_lng = lng + dx_km / (KM_PER_DEG_LNG_EQUATOR * np.cos(np.radians(lat)))
    return new_lat, new_lng


def distance_km(lat1, lng1, lat2, lng2):
    """Straight-line distance; accurate at city scale."""
    mean_lat = np.radians((lat1 + lat2) / 2.0)
    dx = (lng2 - lng1) * KM_PER_DEG_LNG_EQUATOR * np.cos(mean_lat)
    dy = (lat2 - lat1) * KM_PER_DEG_LAT
    return np.hypot(dx, dy)
