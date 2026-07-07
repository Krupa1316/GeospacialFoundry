"""
foundry/core/timeseries.py
TimescaleDB hypertable management + PostGIS spatial queries.
Stage 7: geospatial time-series persistence for matched records.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from core.connections import TimescaleConnection


# ─────────────────────────────────────────────────────────────────────────────
# Schema: hypertables + PostGIS
# ─────────────────────────────────────────────────────────────────────────────

_HYPERTABLE_SCHEMA = """
CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE IF NOT EXISTS positions (
    time         TIMESTAMPTZ  NOT NULL,
    domain       TEXT         NOT NULL,
    entity_id    TEXT         NOT NULL,
    class_name   TEXT         NOT NULL,
    class_id     TEXT,
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION,
    geom         GEOMETRY(Point, 4326),
    properties   JSONB        DEFAULT '{}'
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM timescaledb_information.hypertables
        WHERE hypertable_name = 'positions'
    ) THEN
        PERFORM create_hypertable('positions', 'time');
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_positions_domain ON positions (domain, time DESC);
CREATE INDEX IF NOT EXISTS idx_positions_entity ON positions (entity_id, time DESC);
CREATE INDEX IF NOT EXISTS idx_positions_class ON positions (class_name, time DESC);
CREATE INDEX IF NOT EXISTS idx_positions_geom ON positions USING GIST (geom);
"""


def ensure_hypertables(ts: TimescaleConnection | None = None) -> None:
    """Create the positions hypertable + PostGIS extension if not present."""
    ts = ts or TimescaleConnection()
    ts.get_conn()
    with ts.get_conn().cursor() as cur:
        cur.execute(_HYPERTABLE_SCHEMA)


# ─────────────────────────────────────────────────────────────────────────────
# Write: insert position records
# ─────────────────────────────────────────────────────────────────────────────

def write_position(
    ts: TimescaleConnection,
    domain: str,
    entity_id: str,
    class_name: str,
    lat: float,
    lon: float,
    properties: dict[str, Any] | None = None,
    class_id: str | None = None,
    timestamp: datetime | None = None,
) -> None:
    """Write a single position record to the positions hypertable."""
    ts_val = timestamp or datetime.now(timezone.utc)
    props_json = json.dumps(properties or {})
    ts.execute(
        """
        INSERT INTO positions (time, domain, entity_id, class_name, class_id,
                               lat, lon, geom, properties)
        VALUES (%s, %s, %s, %s, %s, %s, %s, ST_SetSRID(ST_MakePoint(%s, %s), 4326), %s)
        """,
        (ts_val, domain, entity_id, class_name, class_id,
         lat, lon, lon, lat, props_json),
    )


def write_position_batch(
    ts: TimescaleConnection,
    records: list[dict[str, Any]],
) -> int:
    """Write a batch of position records. Each dict must have:
    domain, entity_id, class_name, lat, lon.
    Optional: properties, class_id, timestamp.
    Returns the count of records written.
    """
    count = 0
    for rec in records:
        lat = rec.get("lat") or rec.get("latitude")
        lon = rec.get("lon") or rec.get("longitude")
        if lat is None or lon is None:
            continue
        write_position(
            ts=ts,
            domain=rec["domain"],
            entity_id=rec["entity_id"],
            class_name=rec["class_name"],
            lat=float(lat),
            lon=float(lon),
            properties=rec.get("properties"),
            class_id=rec.get("class_id"),
            timestamp=rec.get("timestamp"),
        )
        count += 1
    return count


# ─────────────────────────────────────────────────────────────────────────────
# Read: spatial + temporal queries
# ─────────────────────────────────────────────────────────────────────────────

def query_positions(
    ts: TimescaleConnection,
    domain: str | None = None,
    class_name: str | None = None,
    entity_id: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Query position records with optional filters."""
    clauses = []
    params: list[Any] = []

    if domain:
        clauses.append("domain = %s")
        params.append(domain)
    if class_name:
        clauses.append("class_name = %s")
        params.append(class_name)
    if entity_id:
        clauses.append("entity_id = %s")
        params.append(entity_id)
    if since:
        clauses.append("time >= %s")
        params.append(since)
    if until:
        clauses.append("time <= %s")
        params.append(until)

    where = "WHERE " + " AND ".join(clauses) if clauses else ""
    params.append(limit)

    return ts.fetch(
        f"""
        SELECT time, domain, entity_id, class_name, class_id,
               lat, lon, properties
        FROM positions
        {where}
        ORDER BY time DESC
        LIMIT %s
        """,
        tuple(params),
    )


def query_radius(
    ts: TimescaleConnection,
    center_lat: float,
    center_lon: float,
    radius_meters: float,
    domain: str | None = None,
    since: datetime | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Find all positions within a radius of a point (PostGIS ST_DWithin)."""
    clauses = [
        "ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography, %s)"
    ]
    params: list[Any] = [center_lon, center_lat, radius_meters]

    if domain:
        clauses.append("domain = %s")
        params.append(domain)
    if since:
        clauses.append("time >= %s")
        params.append(since)

    where = "WHERE " + " AND ".join(clauses)
    params.append(limit)

    return ts.fetch(
        f"""
        SELECT time, domain, entity_id, class_name, class_id,
               lat, lon, properties,
               ST_Distance(geom::geography, ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography) AS distance_m
        FROM positions
        {where}
        ORDER BY time DESC
        LIMIT %s
        """,
        (center_lon, center_lat, *params),
    )


def query_bbox(
    ts: TimescaleConnection,
    min_lat: float,
    min_lon: float,
    max_lat: float,
    max_lon: float,
    domain: str | None = None,
    since: datetime | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Find all positions within a bounding box."""
    clauses = [
        "geom && ST_MakeEnvelope(%s, %s, %s, %s, 4326)"
    ]
    params: list[Any] = [min_lon, min_lat, max_lon, max_lat]

    if domain:
        clauses.append("domain = %s")
        params.append(domain)
    if since:
        clauses.append("time >= %s")
        params.append(since)

    where = "WHERE " + " AND ".join(clauses)
    params.append(limit)

    return ts.fetch(
        f"""
        SELECT time, domain, entity_id, class_name, class_id,
               lat, lon, properties
        FROM positions
        {where}
        ORDER BY time DESC
        LIMIT %s
        """,
        tuple(params),
    )


def domain_stats(ts: TimescaleConnection) -> list[dict[str, Any]]:
    """Get per-domain counts and time ranges."""
    return ts.fetch("""
        SELECT domain,
               COUNT(*) AS record_count,
               COUNT(DISTINCT entity_id) AS entity_count,
               MIN(time) AS earliest,
               MAX(time) AS latest
        FROM positions
        GROUP BY domain
        ORDER BY domain
    """)
