"""
PII masking — auto-mask location for public API tier.
GDPR-ready: precise lat/lon reduced to city-level for free tier.
"""
from typing import Any


def mask_precise_location(lat: float | None, lon: float | None, precision: int = 2) -> tuple[float, float] | None:
    """
    Reduce precision: (40.7128, -74.0060) -> (40.71, -74.01) for privacy.
    precision=2 ≈ 1km; precision=1 ≈ 10km.
    """
    if lat is None or lon is None:
        return None
    factor = 10 ** precision
    return (round(lat * factor) / factor, round(lon * factor) / factor)


def mask_for_tier(record: dict[str, Any], tier: str) -> dict[str, Any]:
    """
    Apply tier-based masking:
    - free: city-level only, no precise coords
    - pro: precision=2
    - enterprise: no masking
    """
    out = record.copy()
    if tier == "enterprise":
        return out
    lat, lon = record.get("lat"), record.get("lon")
    if lat is not None and lon is not None:
        if tier == "free":
            out["lat"] = round(lat, 1)  # ~100km
            out["lon"] = round(lon, 1)
            out["_location_masked"] = True
        elif tier == "pro":
            masked = mask_precise_location(lat, lon, precision=2)
            if masked:
                out["lat"], out["lon"] = masked
    return out
