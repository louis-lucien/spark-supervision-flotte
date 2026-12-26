"""Calculs géographiques vectorisés (numpy), utilisés dans les UDF pandas et l'état par camion."""
from __future__ import annotations

import numpy as np

from .config import ROUTES, VILLES

R_KM = 6371.0
_CITY_LAT = np.radians(np.array([v["lat"] for v in VILLES.values()]))
_CITY_LON = np.radians(np.array([v["lon"] for v in VILLES.values()]))


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 2 * R_KM * np.arcsin(np.sqrt(a))


def distance_ville_km(lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    """Distance à la ville (ou au dépôt) la plus proche, pour chaque point."""
    la, lo = np.radians(lat)[:, None], np.radians(lon)[:, None]
    a = np.sin((_CITY_LAT - la) / 2) ** 2 + np.cos(la) * np.cos(_CITY_LAT) * np.sin((_CITY_LON - lo) / 2) ** 2
    return (2 * R_KM * np.arcsin(np.sqrt(a))).min(axis=1)


def distance_route_km(route_ids, lat, lon) -> np.ndarray:
    """Distance de chaque point à l'axe (polyligne) de sa route, en projection locale équirectangulaire."""
    out = np.full(len(lat), np.nan)
    lat, lon, route_ids = np.asarray(lat, float), np.asarray(lon, float), np.asarray(route_ids)
    for rid in np.unique(route_ids):
        pts = ROUTES.get(rid)
        if not pts:
            continue
        mask = route_ids == rid
        k = np.cos(np.radians(lat[mask]))
        px, py = lon[mask] * 111.32 * k, lat[mask] * 110.57
        best = np.full(mask.sum(), np.inf)
        for (la1, lo1), (la2, lo2) in zip(pts, pts[1:]):
            ax, ay = lo1 * 111.32 * k, la1 * 110.57
            bx, by = lo2 * 111.32 * k, la2 * 110.57
            dx, dy = bx - ax, by - ay
            t = np.clip(((px - ax) * dx + (py - ay) * dy) / np.maximum(dx * dx + dy * dy, 1e-9), 0, 1)
            best = np.minimum(best, np.hypot(px - (ax + t * dx), py - (ay + t * dy)))
        out[mask] = best
    return out
