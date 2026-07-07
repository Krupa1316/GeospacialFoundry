"""
foundry/api/routers/geo.py
API endpoints for timeseries and geospatial data queries.
"""
from fastapi import APIRouter, Query
from typing import Any, Optional
from datetime import datetime, timezone
from core.connections import TimescaleConnection
from core.timeseries import query_positions, query_radius, domain_stats

router = APIRouter()

@router.get("/stats")
def get_geo_stats() -> list[dict[str, Any]]:
    """Get domain recording statistics."""
    ts = TimescaleConnection()
    return domain_stats(ts)

@router.get("/positions")
def get_recent_positions(
    domain: Optional[str] = None,
    class_name: Optional[str] = None,
    limit: int = Query(100, le=1000),
) -> list[dict[str, Any]]:
    """Get the most recent entity positions worldwide."""
    ts = TimescaleConnection()
    return query_positions(ts, domain=domain, class_name=class_name, limit=limit)

@router.get("/search/radius")
def get_positions_radius(
    lat: float,
    lon: float,
    radius_km: float,
    domain: Optional[str] = None,
    limit: int = Query(100, le=1000),
) -> list[dict[str, Any]]:
    """Search for objects within a specified radius (in kilometers) using PostGIS ST_DWithin."""
    ts = TimescaleConnection()
    return query_radius(
        ts, 
        center_lat=lat, 
        center_lon=lon, 
        radius_meters=radius_km * 1000, 
        domain=domain, 
        limit=limit
    )
