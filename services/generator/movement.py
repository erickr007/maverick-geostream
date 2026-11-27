"""How devices move during a simulated day: itineraries and interpolated positions."""
import numpy as np

from models.devicebatch import DeviceBatch
from services.generator.constants import DAY_MS, HOUR_MS
from services.utility.geo import distance_km

SPEED_MPS = {"walking": 1.4, "driving": 12.0}
DEPART_HOUR_RANGE = (6.0, 10.0)
DWELL_HOURS_RANGE = (0.5, 3.0)
MAX_STOPS = 3


def _leg_mode(rng, behavior: str) -> str:
    """Travel mode for one leg. Only mixed devices draw a random number here."""
    if behavior == "mixed":
        return str(rng.choice(["walking", "driving"]))
    return "walking" if behavior == "walking" else "driving"


def _travel_ms(from_lat, from_lng, to_lat, to_lng, mode: str) -> int:
    """Integer travel time in ms, never less than 1 so waypoint times strictly increase."""
    dist_m = distance_km(from_lat, from_lng, to_lat, to_lng) * 1000
    return max(1, int(dist_m / SPEED_MPS[mode] * 1000))


def itinerary(rng, block: DeviceBatch, i: int, day_start_ms: int):
    """Waypoints (times, lats, lngs) for device i of the block on one day.

    Returns an int64 times array and float64 lat/lng arrays of equal length,
    times strictly increasing, first time == day_start_ms, last time == day_start_ms + DAY_MS.

    Random draw order (part of the data's contract; don't reorder):
      number of stops, which stops, departure time, then per stop: leg mode, dwell;
      then the mode of the final leg home.
    """
    home_lat, home_lng = float(block.home_lat[i]), float(block.home_lng[i])
    a_lat, a_lng = block.anchors(i)
    day_end = day_start_ms + DAY_MS
    behavior = block.behavior[i]
    anchor_count = len(a_lat)

    # 1. Stationary or no anchors: stay home all day.
    if behavior == "stationary" or anchor_count == 0:
        return (np.array([day_start_ms, day_end], dtype=np.int64),
                np.array([home_lat, home_lat], dtype=np.float64),
                np.array([home_lng, home_lng], dtype=np.float64))

    # 2. Choose stops and build the route: home -> stops -> home.
    num_stops = int(rng.choice(np.arange(1, min(MAX_STOPS, anchor_count) + 1)))
    stop_indices = rng.choice(anchor_count, size=num_stops, replace=False)
    stops = list(zip(a_lat[stop_indices], a_lng[stop_indices]))

    # 3. Walk the route, appending (time, lat, lng) for each arrival and departure.
    waypoints = [(day_start_ms, home_lat, home_lng)]
    t = day_start_ms + int(rng.uniform(*DEPART_HOUR_RANGE) * HOUR_MS)   # departure
    waypoints.append((t, home_lat, home_lng))
    prev_lat, prev_lng = home_lat, home_lng

    for stop_lat, stop_lng in stops:
        mode = _leg_mode(rng, behavior)
        dwell_hours = rng.uniform(*DWELL_HOURS_RANGE)

        t += _travel_ms(prev_lat, prev_lng, stop_lat, stop_lng, mode)   # arrive
        waypoints.append((t, float(stop_lat), float(stop_lng)))

        t += max(1, int(dwell_hours * HOUR_MS))                         # leave
        waypoints.append((t, float(stop_lat), float(stop_lng)))
        prev_lat, prev_lng = stop_lat, stop_lng

    # Return home from the last stop.
    mode = _leg_mode(rng, behavior)
    t += _travel_ms(prev_lat, prev_lng, home_lat, home_lng, mode)       # arrive home
    waypoints.append((t, home_lat, home_lng))

    # 4. Drop waypoints at or after day_end; end the day wherever the device last was.
    waypoints = [w for w in waypoints if w[0] < day_end]
    _, last_lat, last_lng = waypoints[-1]
    waypoints.append((day_end, last_lat, last_lng))

    wp_times, wp_lats, wp_lngs = zip(*waypoints)
    return (np.array(wp_times, dtype=np.int64),
            np.array(wp_lats, dtype=np.float64),
            np.array(wp_lngs, dtype=np.float64))


def positions_at(ts, wp_times, wp_lats, wp_lngs):
    """Device position at each ping time, interpolated along the waypoints."""
    lat = np.interp(ts, wp_times, wp_lats)
    lng = np.interp(ts, wp_times, wp_lngs)
    return lat, lng
