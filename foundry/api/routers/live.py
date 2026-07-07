"""
foundry/api/routers/live.py
Live external data source endpoints for Stage 4 preparation.
"""
from __future__ import annotations

from typing import Any
from datetime import datetime, timezone
from pathlib import Path
import asyncio
import json
import os
import threading
import time

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from core.connections import MemgraphConnection, TimescaleConnection
from core.connections import RedisConnection
from core.connections import QdrantConnection, MinioConnection

from connectors.live_sources import (
    fetch_source_payload,
    list_live_sources,
    normalize_live_payload,
)


router = APIRouter()

_SOURCE_MIN_REFRESH_SECONDS = {
    "aviation": 120,
    "maritime": 60,
    "events": 60,
    "war": 300,
    "satellites": 7200,
    "zyte": 30,
}
_SOURCE_ERROR_RETRY_SECONDS = 30
_SOURCE_EMPTY_RETRY_SECONDS = max(5, int(float(os.getenv("LIVE_SOURCE_EMPTY_RETRY_SECONDS", "15") or "15")))
_SOURCE_CACHE: dict[str, dict[str, Any]] = {}
_SOURCE_LOCKS: dict[str, threading.Lock] = {}

_AGGREGATE_CACHE_SECONDS = max(0.1, float(os.getenv("LIVE_AGGREGATE_CACHE_SECONDS", "1.5") or "1.5"))
_AGGREGATE_CACHE: dict[str, dict[str, Any]] = {}
_AGGREGATE_LOCK = threading.Lock()
_USE_REDIS_CACHE = str(os.getenv("LIVE_USE_REDIS_CACHE", "true")).lower() in {"1", "true", "yes", "on"}
_REDIS_CACHE_PREFIX = os.getenv("LIVE_REDIS_CACHE_PREFIX", "foundry:live")
_REDIS_CACHE_TTL_SECONDS = max(1, int(float(os.getenv("LIVE_REDIS_CACHE_TTL_SECONDS", "2") or "2")))
_REDIS_LOCK_SECONDS = max(1, int(float(os.getenv("LIVE_REDIS_LOCK_SECONDS", "5") or "5")))
_REDIS_CLIENT = None
_REDIS_INIT_ATTEMPTED = False


def _get_redis_client():
    global _REDIS_CLIENT, _REDIS_INIT_ATTEMPTED
    if not _USE_REDIS_CACHE:
        return None
    if _REDIS_INIT_ATTEMPTED:
        return _REDIS_CLIENT

    _REDIS_INIT_ATTEMPTED = True
    try:
        client = RedisConnection().get_client()
        client.ping()
        _REDIS_CLIENT = client
    except Exception:
        _REDIS_CLIENT = None
    return _REDIS_CLIENT


def _release_redis_lock(client: Any, lock_key: str, token: str) -> None:
    try:
        client.eval(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            1,
            lock_key,
            token,
        )
    except Exception:
        pass


def _safe_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _extract_point(source: str, item: dict[str, Any]) -> dict[str, Any] | None:
    lat = _safe_float(item.get("latitude"))
    lon = _safe_float(item.get("longitude"))
    if lat is None or lon is None:
        return None

    if source == "aviation":
        entity_id = item.get("icao24")
        label = item.get("callsign") or item.get("icao24")
        altitude = _safe_float(item.get("altitude"))
    elif source == "maritime":
        entity_id = item.get("mmsi")
        label = item.get("ship_name") or item.get("mmsi")
        altitude = None
    elif source == "events":
        entity_id = item.get("event_id_src")
        label = item.get("description") or item.get("event_type")
        altitude = None
    elif source == "war":
        entity_id = item.get("event_id_src")
        label = item.get("description") or "war_conflict"
        altitude = None
    elif source == "satellites":
        entity_id = item.get("satellite_id")
        label = item.get("name") or item.get("satellite_id")
        altitude = _safe_float(item.get("altitude_km"))
        if altitude is not None:
            altitude = altitude * 1000.0
    else:
        entity_id = None
        label = None
        altitude = None

    return {
        "source": source,
        "entity_id": entity_id,
        "label": label,
        "latitude": lat,
        "longitude": lon,
        "altitude_m": altitude,
    }


def _get_source_data(source: str, limit_per_source: int) -> dict[str, Any]:
    now = time.time()
    cached = _SOURCE_CACHE.get(source)
    min_refresh = _SOURCE_MIN_REFRESH_SECONDS.get(source, 60)
    error_retry = _SOURCE_ERROR_RETRY_SECONDS
    source_lock = _SOURCE_LOCKS.setdefault(source, threading.Lock())

    if cached:
        age = now - float(cached.get("fetched_ts", 0))
        cached_status = str(cached.get("status", "ok"))
        refresh_window = min_refresh if cached_status == "ok" else error_retry
        if cached_status == "ok" and len(cached.get("normalized", []) or []) == 0:
            refresh_window = min(refresh_window, _SOURCE_EMPTY_RETRY_SECONDS)
        if age < refresh_window:
            normalized = cached.get("normalized", [])[:limit_per_source]
            return {
                "status": cached.get("status", "ok"),
                "upstream_url": cached.get("upstream_url"),
                "normalized": normalized,
                "normalized_count": len(normalized),
                "cache_age_sec": round(age, 1),
                "error": cached.get("error"),
            }

    if not source_lock.acquire(blocking=False):
        if cached:
            normalized = cached.get("normalized", [])[:limit_per_source]
            return {
                "status": cached.get("status", "ok"),
                "upstream_url": cached.get("upstream_url"),
                "normalized": normalized,
                "normalized_count": len(normalized),
                "cache_age_sec": round(max(0.0, now - float(cached.get("fetched_ts", now))), 1),
                "error": cached.get("error"),
            }
        source_lock.acquire()

    try:
        now = time.time()
        cached = _SOURCE_CACHE.get(source)
        if cached:
            age = now - float(cached.get("fetched_ts", 0))
            cached_status = str(cached.get("status", "ok"))
            refresh_window = min_refresh if cached_status == "ok" else error_retry
            if cached_status == "ok" and len(cached.get("normalized", []) or []) == 0:
                refresh_window = min(refresh_window, _SOURCE_EMPTY_RETRY_SECONDS)
            if age < refresh_window:
                normalized = cached.get("normalized", [])[:limit_per_source]
                return {
                    "status": cached.get("status", "ok"),
                    "upstream_url": cached.get("upstream_url"),
                    "normalized": normalized,
                    "normalized_count": len(normalized),
                    "cache_age_sec": round(age, 1),
                    "error": cached.get("error"),
                }

        payload = fetch_source_payload(source=source, query={"limit": limit_per_source})
        normalized = normalize_live_payload(source=source, payload=payload["payload"], limit=limit_per_source)
        _SOURCE_CACHE[source] = {
            "status": "ok",
            "upstream_url": payload.get("url"),
            "normalized": normalized,
            "fetched_ts": now,
            "error": None,
        }
        return {
            "status": "ok",
            "upstream_url": payload.get("url"),
            "normalized": normalized,
            "normalized_count": len(normalized),
            "cache_age_sec": 0.0,
            "error": None,
        }
    except Exception as exc:
        error_text = str(exc)
        is_rate_limited = "429" in error_text or "rate-limited" in error_text.lower()

        if is_rate_limited:
            stale_data = cached.get("normalized", []) if cached else []
            stale_normalized = stale_data[:limit_per_source]
            _SOURCE_CACHE[source] = {
                "status": "rate_limited",
                "upstream_url": cached.get("upstream_url") if cached else None,
                "normalized": stale_data,
                "fetched_ts": now,
                "error": error_text,
            }
            return {
                "status": "rate_limited",
                "upstream_url": cached.get("upstream_url") if cached else None,
                "normalized": stale_normalized,
                "normalized_count": len(stale_normalized),
                "cache_age_sec": 0.0,
                "error": error_text,
            }

        if cached and cached.get("normalized"):
            stale_normalized = cached.get("normalized", [])[:limit_per_source]
            _SOURCE_CACHE[source] = {
                "status": "stale",
                "upstream_url": cached.get("upstream_url"),
                "normalized": cached.get("normalized", []),
                "fetched_ts": now,
                "error": error_text,
            }
            return {
                "status": "stale",
                "upstream_url": cached.get("upstream_url"),
                "normalized": stale_normalized,
                "normalized_count": len(stale_normalized),
                "cache_age_sec": 0.0,
                "error": error_text,
            }

        _SOURCE_CACHE[source] = {
            "status": "error",
            "upstream_url": cached.get("upstream_url") if cached else None,
            "normalized": cached.get("normalized", []) if cached else [],
            "fetched_ts": now,
            "error": error_text,
        }
        stale_normalized = _SOURCE_CACHE[source]["normalized"][:limit_per_source]
        return {
            "status": "error",
            "upstream_url": _SOURCE_CACHE[source]["upstream_url"],
            "normalized": stale_normalized,
            "normalized_count": len(stale_normalized),
            "cache_age_sec": 0.0,
            "error": error_text,
        }
    finally:
        source_lock.release()


def _build_live_aggregate(limit_per_source: int, include_errors: bool) -> dict[str, Any]:
    sources = ["aviation", "maritime", "events", "war", "satellites", "zyte"]
    points: list[dict[str, Any]] = []
    by_source: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, Any]] = []

    for source in sources:
        source_data = _get_source_data(source, limit_per_source)
        normalized = source_data["normalized"]

        source_points = []
        for item in normalized:
            point = _extract_point(source, item)
            if point:
                source_points.append(point)
                points.append(point)

        by_source[source] = {
            "status": source_data["status"],
            "upstream_url": source_data.get("upstream_url"),
            "normalized_count": source_data.get("normalized_count", 0),
            "mapped_points": len(source_points),
            "cache_age_sec": source_data.get("cache_age_sec", 0.0),
        }

        if source_data.get("error") and source_data.get("status") in {"error", "rate_limited", "stale"}:
            errors.append({"source": source, "error": source_data["error"]})

    response: dict[str, Any] = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "total_points": len(points),
        "by_source": by_source,
        "points": points,
    }
    if include_errors:
        response["errors"] = errors
    return response


def _get_cached_aggregate(limit_per_source: int, include_errors: bool) -> dict[str, Any]:
    cache_key = f"{limit_per_source}:{1 if include_errors else 0}"
    now = time.time()

    redis_client = _get_redis_client()
    redis_cache_key = f"{_REDIS_CACHE_PREFIX}:agg:{cache_key}"
    redis_lock_key = f"{redis_cache_key}:lock"

    if redis_client is not None:
        try:
            redis_value = redis_client.get(redis_cache_key)
            if redis_value:
                return json.loads(redis_value)
        except Exception:
            pass

    cached = _AGGREGATE_CACHE.get(cache_key)
    if cached and (now - float(cached.get("ts", 0.0))) < _AGGREGATE_CACHE_SECONDS:
        return cached["payload"]

    if redis_client is not None:
        lock_token = f"{time.time_ns()}"
        lock_acquired = False
        try:
            lock_acquired = bool(
                redis_client.set(redis_lock_key, lock_token, nx=True, ex=_REDIS_LOCK_SECONDS)
            )
        except Exception:
            lock_acquired = False

        if lock_acquired:
            try:
                payload = _build_live_aggregate(limit_per_source=limit_per_source, include_errors=include_errors)
                _AGGREGATE_CACHE[cache_key] = {"ts": time.time(), "payload": payload}
                try:
                    redis_client.setex(redis_cache_key, _REDIS_CACHE_TTL_SECONDS, json.dumps(payload))
                except Exception:
                    pass
                return payload
            finally:
                _release_redis_lock(redis_client, redis_lock_key, lock_token)

        for _ in range(3):
            time.sleep(0.05)
            try:
                redis_value = redis_client.get(redis_cache_key)
                if redis_value:
                    payload = json.loads(redis_value)
                    _AGGREGATE_CACHE[cache_key] = {"ts": time.time(), "payload": payload}
                    return payload
            except Exception:
                break

    if not _AGGREGATE_LOCK.acquire(blocking=False):
        cached = _AGGREGATE_CACHE.get(cache_key)
        if cached:
            return cached["payload"]
        with _AGGREGATE_LOCK:
            cached = _AGGREGATE_CACHE.get(cache_key)
            if cached and (time.time() - float(cached.get("ts", 0.0))) < _AGGREGATE_CACHE_SECONDS:
                return cached["payload"]
            payload = _build_live_aggregate(limit_per_source=limit_per_source, include_errors=include_errors)
            _AGGREGATE_CACHE[cache_key] = {"ts": time.time(), "payload": payload}
            return payload

    try:
        cached = _AGGREGATE_CACHE.get(cache_key)
        if cached and (time.time() - float(cached.get("ts", 0.0))) < _AGGREGATE_CACHE_SECONDS:
            return cached["payload"]
        payload = _build_live_aggregate(limit_per_source=limit_per_source, include_errors=include_errors)
        _AGGREGATE_CACHE[cache_key] = {"ts": time.time(), "payload": payload}
        if redis_client is not None:
            try:
                redis_client.setex(redis_cache_key, _REDIS_CACHE_TTL_SECONDS, json.dumps(payload))
            except Exception:
                pass
        return payload
    finally:
        _AGGREGATE_LOCK.release()


def _safe_call(fn, default: Any = None) -> Any:
    try:
        return fn()
    except Exception:
        return default


def _get_ontology_change_metrics(ts: TimescaleConnection, recent_limit: int = 10) -> dict[str, Any]:
    totals_rows = _safe_call(
        lambda: ts.fetch(
            """
            SELECT
              count(*)::int AS total_changes,
              count(*) FILTER (WHERE triggered_by = 'auto_inference')::int AS auto_changes,
              count(*) FILTER (WHERE COALESCE(triggered_by, '') <> 'auto_inference')::int AS manual_changes,
              count(*) FILTER (WHERE rolled_back = TRUE)::int AS rolled_back_changes
            FROM ontology_change_events
            """
        ),
        [],
    )
    totals = totals_rows[0] if totals_rows else {
        "total_changes": 0,
        "auto_changes": 0,
        "manual_changes": 0,
        "rolled_back_changes": 0,
    }

    last_24h_rows = _safe_call(
        lambda: ts.fetch(
            """
            SELECT
              count(*)::int AS total_changes_24h,
              count(*) FILTER (WHERE triggered_by = 'auto_inference')::int AS auto_changes_24h,
              count(*) FILTER (WHERE COALESCE(triggered_by, '') <> 'auto_inference')::int AS manual_changes_24h
            FROM ontology_change_events
            WHERE timestamp >= NOW() - INTERVAL '24 hours'
            """
        ),
        [],
    )
    last_24h = last_24h_rows[0] if last_24h_rows else {
        "total_changes_24h": 0,
        "auto_changes_24h": 0,
        "manual_changes_24h": 0,
    }

    recent_auto = _safe_call(
        lambda: ts.fetch(
            """
            SELECT event_id, event_type, entity_id, timestamp, severity, triggered_by, rolled_back
            FROM ontology_change_events
            WHERE triggered_by = 'auto_inference'
            ORDER BY timestamp DESC
            LIMIT %s
            """,
            (recent_limit,),
        ),
        [],
    )

    top_auto_event_types = _safe_call(
        lambda: ts.fetch(
            """
            SELECT event_type, count(*)::int AS count
            FROM ontology_change_events
            WHERE triggered_by = 'auto_inference'
            GROUP BY event_type
            ORDER BY count DESC
            LIMIT 5
            """
        ),
        [],
    )

    return {
        "total_changes": int(totals.get("total_changes", 0) or 0),
        "auto_changes": int(totals.get("auto_changes", 0) or 0),
        "manual_changes": int(totals.get("manual_changes", 0) or 0),
        "rolled_back_changes": int(totals.get("rolled_back_changes", 0) or 0),
        "total_changes_24h": int(last_24h.get("total_changes_24h", 0) or 0),
        "auto_changes_24h": int(last_24h.get("auto_changes_24h", 0) or 0),
        "manual_changes_24h": int(last_24h.get("manual_changes_24h", 0) or 0),
        "recent_auto_changes": recent_auto,
        "top_auto_event_types": top_auto_event_types,
    }


def _build_platform_status() -> dict[str, Any]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    qd = QdrantConnection()
    rd = RedisConnection()
    mio = MinioConnection()

    memgraph_class_count = _safe_call(
        lambda: int((mg.fetch("MATCH (c:ClassNode) RETURN count(c) AS count") or [{"count": 0}])[0]["count"]),
        0,
    )
    memgraph_node_count = _safe_call(
        lambda: int((mg.fetch("MATCH (n) RETURN count(n) AS count") or [{"count": 0}])[0]["count"]),
        0,
    )

    timescale_change_events = _safe_call(
        lambda: int((ts.fetch("SELECT count(*)::int AS count FROM ontology_change_events") or [{"count": 0}])[0]["count"]),
        0,
    )
    timescale_connector_records = _safe_call(
        lambda: int((ts.fetch("SELECT count(*)::int AS count FROM connector_records") or [{"count": 0}])[0]["count"]),
        0,
    )
    evolution_metrics = _get_ontology_change_metrics(ts, recent_limit=8)

    qdrant_collections = _safe_call(
        lambda: [c.name for c in qd.get_client().get_collections().collections],
        [],
    )
    redis_dbsize = _safe_call(lambda: int(rd.get_client().dbsize()), 0)
    minio_bucket_count = _safe_call(lambda: len(list(mio.get_client().list_buckets())), 0)

    qdrant_port = os.getenv("QDRANT_PORT", "6335")
    minio_console_port = os.getenv("MINIO_CONSOLE_PORT", "9003")

    live_snapshot = _get_cached_aggregate(limit_per_source=20, include_errors=True)

    return {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "services": {
            "memgraph": {
                "status": "ok" if _safe_call(mg.test_connection, False) else "error",
                "metrics": {
                    "class_nodes": memgraph_class_count,
                    "total_nodes": memgraph_node_count,
                },
                "connection": {
                    "uri": os.getenv("MEMGRAPH_URI", "bolt://localhost:7688"),
                    "user": os.getenv("MEMGRAPH_USER", "memgraph"),
                },
                "ui": {
                    "label": "Memgraph Lab",
                    "url": os.getenv("MEMGRAPH_UI_URL", "http://localhost:3000"),
                },
            },
            "timescale": {
                "status": "ok" if _safe_call(ts.test_connection, False) else "error",
                "metrics": {
                    "ontology_change_events": timescale_change_events,
                    "connector_records": timescale_connector_records,
                    "auto_inference_events": evolution_metrics.get("auto_changes", 0),
                    "rolled_back_changes": evolution_metrics.get("rolled_back_changes", 0),
                },
                "connection": {
                    "dsn": os.getenv("TIMESCALE_URI", "postgresql://foundry:foundry@localhost:5434/foundry"),
                },
                "ui": {
                    "label": "DB Client (DBeaver/pgAdmin)",
                    "url": os.getenv("TIMESCALE_UI_URL", ""),
                },
            },
            "qdrant": {
                "status": "ok" if _safe_call(qd.test_connection, False) else "error",
                "metrics": {
                    "collection_count": len(qdrant_collections),
                    "collections": qdrant_collections,
                },
                "connection": {
                    "host": os.getenv("QDRANT_HOST", "localhost"),
                    "port": int(qdrant_port),
                },
                "ui": {
                    "label": "Qdrant Dashboard",
                    "url": os.getenv("QDRANT_UI_URL", f"http://localhost:{qdrant_port}/dashboard"),
                },
            },
            "redis": {
                "status": "ok" if _safe_call(rd.test_connection, False) else "error",
                "metrics": {
                    "db_size": redis_dbsize,
                },
                "connection": {
                    "host": os.getenv("REDIS_HOST", "localhost"),
                    "port": int(os.getenv("REDIS_PORT", "6380")),
                },
                "ui": {
                    "label": "RedisInsight",
                    "url": os.getenv("REDIS_UI_URL", ""),
                },
            },
            "minio": {
                "status": "ok" if _safe_call(mio.test_connection, False) else "error",
                "metrics": {
                    "bucket_count": minio_bucket_count,
                    "bucket": os.getenv("MINIO_BUCKET", "rescue-bucket"),
                },
                "connection": {
                    "endpoint": os.getenv("MINIO_ENDPOINT", "localhost:9002"),
                },
                "ui": {
                    "label": "MinIO Console",
                    "url": os.getenv("MINIO_UI_URL", f"http://localhost:{minio_console_port}"),
                },
            },
        },
        "live_sources": {
            "by_source": live_snapshot.get("by_source", {}),
            "errors": live_snapshot.get("errors", []),
            "total_points": live_snapshot.get("total_points", 0),
        },
        "ontology_evolution": evolution_metrics,
        "links": {
            "earth_view": "/api/v1/live/earth-view",
            "live_aggregate": "/api/v1/live/aggregate?limit_per_source=20&include_errors=true",
            "ontology_status": "/api/v1/live/ontology-status?limit_events=10",
        },
    }


@router.get("/sources")
def get_live_sources() -> dict[str, Any]:
    """List configured live sources and API-key readiness from environment variables."""
    sources = list_live_sources()
    return {
        "count": len(sources),
        "sources": sources,
    }


@router.get("/pull/{source}")
def pull_live_source(
    source: str,
    request: Request,
    limit: int = Query(50, ge=1, le=500),
    raw: bool = Query(False, description="Include raw upstream payload in response."),
    latitude: float | None = Query(None),
    longitude: float | None = Query(None),
    radius_km: float | None = Query(None),
    category_id: int | None = Query(None),
) -> dict[str, Any]:
    """
    Pull current data from one live source.

    Supported sources:
      - aviation
      - maritime
      - events
      - war
      - satellites
      - zyte   (Scrapy Cloud Collections or Zyte Data API)

    Optional query params are passed upstream where applicable.
    For Zyte Collections mode set ZYTE_API_KEY + ZYTE_PROJECT_ID in .env.
    For Zyte Data API mode set ZYTE_EXTRACT_URLS in .env.
    """
    query: dict[str, Any] = dict(request.query_params)
    query.pop("raw", None)

    # Backward compatible convenience params.
    if "limit" not in query:
        query["limit"] = limit
    if latitude is not None:
        query.setdefault("latitude", latitude)
    if longitude is not None:
        query.setdefault("longitude", longitude)
    if radius_km is not None:
        query.setdefault("radius_km", radius_km)
    if category_id is not None:
        query.setdefault("category_id", category_id)

    try:
        result = fetch_source_payload(source=source, query=query)
        normalized = normalize_live_payload(source=source, payload=result["payload"], limit=limit)
        response: dict[str, Any] = {
            "source": result["source"],
            "upstream_url": result["url"],
            "upstream_query": result.get("request_query", {}),
            "normalized_count": len(normalized),
            "normalized_sample": normalized,
        }
        if raw:
            response["raw_payload"] = result["payload"]
        return response
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Upstream fetch failed: {exc}") from exc


@router.get("/pull-all")
def pull_all_sources(limit: int = Query(20, ge=1, le=100)) -> dict[str, Any]:
    """Pull all configured sources and return per-source status + sample size."""
    sources = ["aviation", "maritime", "events", "war", "satellites", "zyte"]
    results = []
    for source in sources:
        try:
            payload = fetch_source_payload(source=source, query={"limit": limit})
            normalized = normalize_live_payload(source=source, payload=payload["payload"], limit=limit)
            results.append(
                {
                    "source": source,
                    "status": "ok",
                    "upstream_url": payload["url"],
                    "normalized_count": len(normalized),
                }
            )
        except Exception as exc:
            results.append(
                {
                    "source": source,
                    "status": "error",
                    "error": str(exc),
                }
            )

    return {
        "requested_sources": len(sources),
        "results": results,
    }


@router.get("/aggregate")
def get_live_aggregate(
    limit_per_source: int = Query(50, ge=1, le=500),
    include_errors: bool = Query(True),
) -> dict[str, Any]:
    """
    Aggregate live data points from all sources for continuous map/globe visualization.
    Intended to be polled periodically by UI clients.
    """
    return _get_cached_aggregate(limit_per_source=limit_per_source, include_errors=include_errors)


@router.get("/ontology-status")
def get_ontology_status(limit_events: int = Query(10, ge=1, le=100)) -> dict[str, Any]:
    """Expose ontology usage and recent registered changes for UI panels."""
    mg = MemgraphConnection()
    ts = TimescaleConnection()

    class_count_rows = mg.fetch("MATCH (c:ClassNode) WHERE c.status = 'active' RETURN count(c) AS count")
    prop_count_rows = mg.fetch("MATCH (:PropertyDescriptor) RETURN count(*) AS count")

    class_count = int(class_count_rows[0]["count"]) if class_count_rows else 0
    property_count = int(prop_count_rows[0]["count"]) if prop_count_rows else 0

    recent = ts.fetch(
        """
        SELECT event_id, event_type, entity_id, timestamp, severity, triggered_by, rolled_back
        FROM ontology_change_events
        ORDER BY timestamp DESC
        LIMIT %s
        """,
        (limit_events,),
    )
    evolution_metrics = _get_ontology_change_metrics(ts, recent_limit=limit_events)

    return {
        "using_ontology": True,
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "active_class_count": class_count,
        "property_count": property_count,
        "change_metrics": evolution_metrics,
        "recent_changes": recent,
    }


@router.get("/platform-status")
def get_platform_status() -> dict[str, Any]:
    """Unified health + metrics snapshot for storage services and live sources."""
    return _build_platform_status()


@router.get("/platform-dashboard", response_class=HTMLResponse)
def get_platform_dashboard() -> HTMLResponse:
    """Serve a compact operational dashboard for storage services and live source health."""
    page_path = Path(__file__).resolve().parents[1] / "static" / "platform_dashboard.html"
    if not page_path.exists():
        raise HTTPException(status_code=404, detail="platform_dashboard.html not found")
    html = page_path.read_text(encoding="utf-8")
    return HTMLResponse(content=html)


@router.websocket("/stream")
async def live_stream(websocket: WebSocket) -> None:
    """WebSocket stream for realtime Earth-view updates."""
    await websocket.accept()
    qp = websocket.query_params
    try:
        limit_per_source = int(qp.get("limit_per_source", "80"))
    except ValueError:
        limit_per_source = 80
    limit_per_source = max(1, min(500, limit_per_source))

    include_errors = str(qp.get("include_errors", "true")).lower() in {"1", "true", "yes", "on"}
    try:
        push_interval = float(qp.get("push_interval", "5"))
    except ValueError:
        push_interval = 5.0
    push_interval = max(1.0, min(60.0, push_interval))

    try:
        while True:
            payload = _build_live_aggregate(limit_per_source=limit_per_source, include_errors=include_errors)
            await websocket.send_json(payload)
            await asyncio.sleep(push_interval)
    except WebSocketDisconnect:
        return


@router.get("/earth-view", response_class=HTMLResponse)
def get_earth_view() -> HTMLResponse:
    """Serve the live Earth-view visualization page."""
    page_path = Path(__file__).resolve().parents[1] / "static" / "earth_view.html"
    if not page_path.exists():
        raise HTTPException(status_code=404, detail="earth_view.html not found")
    html = page_path.read_text(encoding="utf-8")
    return HTMLResponse(content=html)
