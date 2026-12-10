import math
from typing import List, Tuple


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance between two WGS84 points in meters."""
    earth_radius_m = 6_371_000.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * (math.sin(d_lambda / 2.0) ** 2)
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return earth_radius_m * c


def bearing_degrees(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute initial bearing in degrees [0, 360) from point 1 to point 2."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_lambda = math.radians(lon2 - lon1)

    x = math.sin(d_lambda) * math.cos(phi2)
    y = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(d_lambda)
    angle = math.degrees(math.atan2(x, y))
    return (angle + 360.0) % 360.0


def move_towards(
    lat: float, lon: float, target_lat: float, target_lon: float, step_meters: float
) -> Tuple[float, float, bool]:
    """Move point toward target by up to step_meters. Returns (new_lat, new_lon, reached)."""
    dist = haversine_meters(lat, lon, target_lat, target_lon)
    if dist <= step_meters or dist == 0.0:
        return target_lat, target_lon, True

    fraction = step_meters / dist
    new_lat = lat + (target_lat - lat) * fraction
    new_lon = lon + (target_lon - lon) * fraction
    return new_lat, new_lon, False


def point_in_polygon(lat: float, lon: float, polygon: List[List[float]]) -> bool:
    """Ray-casting point-in-polygon check. Polygon vertices are [lat, lon]."""
    inside = False
    n = len(polygon)
    if n < 3:
        return False

    j = n - 1
    for i in range(n):
        yi, xi = polygon[i][0], polygon[i][1]
        yj, xj = polygon[j][0], polygon[j][1]

        intersects = ((yi > lat) != (yj > lat)) and (
            lon < (xj - xi) * (lat - yi) / ((yj - yi) if (yj - yi) != 0.0 else 1e-12) + xi
        )
        if intersects:
            inside = not inside
        j = i

    return inside


def point_in_circle(
    lat: float, lon: float, center_lat: float, center_lon: float, radius_m: float
) -> bool:
    """Check whether point lies within a circular geofence of radius_m meters."""
    return haversine_meters(lat, lon, center_lat, center_lon) <= radius_m
