from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from email.utils import parsedate_to_datetime
from time import time

from dotenv import dotenv_values


@dataclass
class LiveSourceConfig:
    name: str
    env_url: str
    default_url: str
    env_key: str | None = None
    env_key_header: str | None = None
    timeout_seconds: int = 20


SOURCE_CONFIGS: dict[str, LiveSourceConfig] = {
    "aviation": LiveSourceConfig(
        name="aviation",
        env_url="LIVE_AVIATION_URL",
        default_url="https://opensky-network.org/api/states/all",
        env_key="LIVE_AVIATION_API_KEY",
        env_key_header="LIVE_AVIATION_API_KEY_HEADER",
    ),
    "maritime": LiveSourceConfig(
        name="maritime",
        env_url="LIVE_MARITIME_URL",
        default_url="",
        env_key="LIVE_MARITIME_API_KEY",
        env_key_header="LIVE_MARITIME_API_KEY_HEADER",
    ),
    "events": LiveSourceConfig(
        name="events",
        env_url="LIVE_EVENTS_URL",
        default_url="https://earthquake.usgs.gov/fdsnws/event/1/query",
        env_key="LIVE_EVENTS_API_KEY",
        env_key_header="LIVE_EVENTS_API_KEY_HEADER",
    ),
    "war": LiveSourceConfig(
        name="war",
        env_url="LIVE_WAR_URL",
        default_url=(
            "https://api.gdeltproject.org/api/v2/events/query"
        ),
        env_key="LIVE_WAR_API_KEY",
        env_key_header="LIVE_WAR_API_KEY_HEADER",
    ),
    "satellites": LiveSourceConfig(
        name="satellites",
        env_url="LIVE_SATELLITE_URL",
        default_url="https://celestrak.org/NORAD/elements/gp.php",
        env_key=None,
        env_key_header=None,
    ),
    "zyte": LiveSourceConfig(
        name="zyte",
        env_url="ZYTE_COLLECTIONS_URL",
        default_url="https://storage.scrapinghub.com/collections",
        env_key="ZYTE_API_KEY",
        env_key_header=None,  # uses HTTP Basic auth, not a plain header
        timeout_seconds=25,
    ),
}


_ENV_PATH = Path(__file__).resolve().parents[1] / ".env"
_SOURCE_BACKOFF_UNTIL: dict[str, float] = {}
_SOURCE_LAST_REQUEST_TS: dict[str, float] = {}
_SOURCE_LAST_SUCCESS: dict[str, dict[str, Any]] = {}
_SOURCE_RATE_LOCK = threading.Lock()


def _source_min_interval_seconds(source_key: str) -> float:
    default_val = _get_env("LIVE_SOURCE_MIN_INTERVAL_DEFAULT_SEC", "1")
    env_name_map = {
        "aviation": "LIVE_AVIATION_MIN_INTERVAL_SEC",
        "maritime": "LIVE_MARITIME_MIN_INTERVAL_SEC",
        "events": "LIVE_EVENTS_MIN_INTERVAL_SEC",
        "war": "LIVE_WAR_MIN_INTERVAL_SEC",
        "satellites": "LIVE_SATELLITES_MIN_INTERVAL_SEC",
        "zyte": "ZYTE_MIN_INTERVAL_SEC",
    }
    source_val = _get_env(env_name_map.get(source_key, ""), "")

    try:
        interval = float(source_val) if source_val else float(default_val)
    except Exception:
        interval = 1.0

    return max(0.0, min(300.0, interval))


def _build_cached_response(
    source_key: str,
    request_query: dict[str, Any],
) -> dict[str, Any] | None:
    cached = _SOURCE_LAST_SUCCESS.get(source_key)
    if not cached:
        return None

    return {
        "source": source_key,
        "url": cached.get("url"),
        "content_type": cached.get("content_type", "application/json"),
        "request_query": request_query,
        "payload": cached.get("payload", {}),
    }


def _empty_payload_for_source(source_key: str) -> Any:
    if source_key == "aviation":
        return {"states": []}
    if source_key == "maritime":
        return {"records": []}
    if source_key == "events":
        return {"features": []}
    if source_key == "war":
        return {"events": []}
    if source_key == "satellites":
        return []
    if source_key == "zyte":
        return {"items": []}
    return {}


def _build_empty_response(
    source_key: str,
    request_query: dict[str, Any],
    url: str | None = None,
    warning: str | None = None,
) -> dict[str, Any]:
    payload = _empty_payload_for_source(source_key)
    if isinstance(payload, dict) and warning:
        payload["_warning"] = warning
    return {
        "source": source_key,
        "url": url or SOURCE_CONFIGS[source_key].default_url,
        "content_type": "application/json",
        "request_query": request_query,
        "payload": payload,
    }


def _parse_retry_after_seconds(value: str | None, default_seconds: int = 60) -> int:
    if not value:
        return default_seconds

    text = str(value).strip()
    if not text:
        return default_seconds

    try:
        as_int = int(text)
        return max(1, min(3600, as_int))
    except Exception:
        pass

    try:
        dt = parsedate_to_datetime(text)
        delay = int((dt - datetime.now(dt.tzinfo or timezone.utc)).total_seconds())
        return max(1, min(3600, delay))
    except Exception:
        return default_seconds


def _get_env(name: str, default: str = "") -> str:
    runtime_value = os.getenv(name)
    if runtime_value is not None and str(runtime_value).strip():
        return str(runtime_value).strip()

    try:
        file_values = dotenv_values(_ENV_PATH)
    except Exception:
        file_values = {}

    file_value = file_values.get(name)
    if file_value is None:
        return default

    normalized = str(file_value).strip()
    return normalized if normalized else default


def _resolve_url(config: LiveSourceConfig, query: dict[str, Any] | None = None) -> str:
    url = _get_env(config.env_url, config.default_url)
    if not url:
        raise ValueError(
            f"Source '{config.name}' is not configured. Set {config.env_url} in .env"
        )

    api_key = _get_env(config.env_key, "") if config.env_key else ""
    if "{api_key}" in url:
        if not api_key:
            raise ValueError(
                f"Source '{config.name}' URL requires API key placeholder but {config.env_key} is empty"
            )
        url = url.replace("{api_key}", api_key)

    if query:
        qs = urlencode({k: v for k, v in query.items() if v is not None})
        if qs:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}{qs}"

    return url


def _war_fallback_query(primary_url: str, original_query: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    low = primary_url.lower()

    if "/api/v2/doc/doc" in low:
        fallback_url = primary_url.replace("/api/v2/doc/doc", "/api/v2/events/query")
        fallback_query = dict(original_query)
        fallback_query["mode"] = "EventList"
        fallback_query.setdefault("format", "json")
        return fallback_url, fallback_query

    if "/api/v2/events/query" in low:
        fallback_url = primary_url.replace("/api/v2/events/query", "/api/v2/doc/doc")
        fallback_query = dict(original_query)
        fallback_query["mode"] = "ArtList"
        fallback_query.setdefault("format", "json")
        return fallback_url, fallback_query

    return None


def _load_json_credentials() -> dict[str, str]:
    credentials_path = os.path.join(os.path.dirname(__file__), "..", "..", "credentials.json")
    if not os.path.exists(credentials_path):
        return {}
    try:
        with open(credentials_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return {str(k): str(v) for k, v in data.items() if v is not None}
        return {}
    except Exception:
        return {}


def _get_aviation_token() -> str | None:
    client_id = _get_env("LIVE_AVIATION_CLIENT_ID", "")
    client_secret = _get_env("LIVE_AVIATION_CLIENT_SECRET", "")

    if not client_id or not client_secret:
        creds = _load_json_credentials()
        client_id = client_id or creds.get("clientId", "").strip()
        client_secret = client_secret or creds.get("clientSecret", "").strip()

    if not client_id or not client_secret:
        return None

    auth_url = _get_env(
        "LIVE_AVIATION_AUTH_URL",
        "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
    )

    body = urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
    ).encode("utf-8")

    req = Request(
        url=auth_url,
        data=body,
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
    )

    try:
        with urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8", errors="replace"))
        access_token = payload.get("access_token")
        if access_token and isinstance(access_token, str):
            return access_token
        return None
    except Exception:
        return None


def _prepare_query(source: str, query: dict[str, Any] | None) -> dict[str, Any]:
    query = dict(query or {})
    source_key = source.lower().strip()

    if source_key == "events":
        query.setdefault("format", "geojson")
        query.setdefault("orderby", "time")

        # Bound default window to the last 24h unless user explicitly sets time filters.
        if "starttime" not in query and "updatedafter" not in query:
            starttime = (datetime.now(timezone.utc) - timedelta(days=1)).replace(microsecond=0).isoformat()
            query["starttime"] = starttime

        # Convenience mapping from generic params.
        if "radius_km" in query and "maxradiuskm" not in query:
            query["maxradiuskm"] = query.get("radius_km")

    if source_key == "war":
        war_url = _get_env("LIVE_WAR_URL", SOURCE_CONFIGS["war"].default_url).lower()
        query.setdefault("query", "(war OR conflict OR military)")

        # GDELT DOC endpoint expects ArtList/Timeline modes; events/query expects EventList.
        if "/api/v2/doc/doc" in war_url:
            query.setdefault("mode", "ArtList")
        else:
            query.setdefault("mode", "EventList")

        query.setdefault("format", "json")
        query.setdefault("sort", "DateDesc")
        if "maxrecords" not in query:
            # cap to reasonable API usage and payload size
            q_limit = query.get("limit", 25)
            try:
                q_limit = int(q_limit)
            except Exception:
                q_limit = 25
            query["maxrecords"] = max(1, min(250, q_limit))
        query.pop("limit", None)

    if source_key == "satellites":
        # Promote lowercase aliases to CelesTrak uppercase parameters.
        aliases = {
            "catnr": "CATNR",
            "intdes": "INTDES",
            "group": "GROUP",
            "name": "NAME",
            "special": "SPECIAL",
            "format": "FORMAT",
        }
        for alias, canonical in aliases.items():
            if alias in query and canonical not in query:
                query[canonical] = query[alias]

        # CelesTrak GP query contract.
        # One of CATNR / INTDES / GROUP / NAME / SPECIAL should be present.
        # Default to GROUP=STATIONS only if no selector is provided.
        selectors = ["CATNR", "INTDES", "GROUP", "NAME", "SPECIAL"]
        if not any(query.get(selector) for selector in selectors):
            query["GROUP"] = "STATIONS"
        query.setdefault("FORMAT", "JSON")

        # Remove parameters unsupported by CelesTrak GP endpoint.
        for k in [
            "limit", "raw", "latitude", "longitude", "radius_km", "category_id",
            "lat", "lon", "radius", "category",
        ]:
            query.pop(k, None)

        # Keep only known CelesTrak query keys.
        allowed = {
            "CATNR", "INTDES", "GROUP", "NAME", "SPECIAL", "FORMAT"
        }
        query = {k: v for k, v in query.items() if k in allowed and v is not None and str(v) != ""}

    if source_key == "zyte":
        # _fetch_zyte_payload only uses `limit` and `start_after` from the query.
        # All other keys are forwarded as-is so callers can pass custom filters,
        # but we ensure the standard keys have sensible defaults.
        query.setdefault("limit", 50)
        # Remove keys that have no meaning for the Zyte fetch path
        for k in ["latitude", "longitude", "radius_km", "lat", "lon", "raw"]:
            query.pop(k, None)

    return query


def _build_headers(config: LiveSourceConfig) -> dict[str, str]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "FoundryLiveConnector/1.0 (+https://foundry.local)",
    }

    if config.name == "aviation":
        token = _get_aviation_token()
        if token:
            headers["Authorization"] = f"Bearer {token}"
            return headers

    if not config.env_key:
        return headers

    key = _get_env(config.env_key, "")
    if not key:
        return headers

    header_name = _get_env(config.env_key_header or "", "") if config.env_key_header else ""
    if header_name:
        headers[header_name] = key
    else:
        headers["Authorization"] = f"Bearer {key}"
    return headers


def fetch_source_payload(source: str, query: dict[str, Any] | None = None) -> dict[str, Any]:
    source_key = source.lower().strip()
    if source_key not in SOURCE_CONFIGS:
        raise ValueError(f"Unsupported source '{source}'. Supported: {', '.join(sorted(SOURCE_CONFIGS))}")

    config = SOURCE_CONFIGS[source_key]
    prepared_query = _prepare_query(source_key, query)
    now_ts = time()
    min_interval = _source_min_interval_seconds(source_key)
    backoff_until = _SOURCE_BACKOFF_UNTIL.get(source_key, 0.0)

    with _SOURCE_RATE_LOCK:
        if backoff_until > now_ts:
            cached = _build_cached_response(source_key, prepared_query)
            if cached is not None:
                return cached

            retry_in = int(backoff_until - now_ts)
            return _build_empty_response(
                source_key,
                prepared_query,
                warning=f"Source '{source_key}' temporarily rate-limited. Retry in {retry_in}s",
            )

        last_ts = _SOURCE_LAST_REQUEST_TS.get(source_key, 0.0)
        wait_for = (last_ts + min_interval) - now_ts
        if wait_for > 0:
            cached = _build_cached_response(source_key, prepared_query)
            if cached is not None:
                return cached

            retry_in = int(wait_for) + 1
            return _build_empty_response(
                source_key,
                prepared_query,
                warning=(
                    f"Source '{source_key}' locally throttled to one request every {min_interval:.1f}s. "
                    f"Retry in {retry_in}s"
                ),
            )

        _SOURCE_LAST_REQUEST_TS[source_key] = now_ts

    url = _resolve_url(config, query=prepared_query)
    headers = _build_headers(config)

    if source_key == "maritime" and url.lower().startswith(("ws://", "wss://")):
        body_json = _fetch_aisstream_payload(url=url, limit=query.get("limit", 50) if isinstance(query, dict) else 50)
        response = {
            "source": source_key,
            "url": url,
            "content_type": "application/json",
            "request_query": prepared_query,
            "payload": body_json,
        }
        _SOURCE_LAST_SUCCESS[source_key] = {
            "url": response["url"],
            "content_type": response["content_type"],
            "payload": response["payload"],
        }
        return response

    if source_key == "zyte":
        body_json = _fetch_zyte_payload(query=prepared_query)
        response = {
            "source": source_key,
            "url": url,
            "content_type": "application/json",
            "request_query": prepared_query,
            "payload": body_json,
        }
        _SOURCE_LAST_SUCCESS[source_key] = {
            "url": response["url"],
            "content_type": response["content_type"],
            "payload": response["payload"],
        }
        return response

    request_attempts: list[tuple[str, dict[str, Any]]] = [(url, prepared_query)]
    if source_key == "war":
        fallback = _war_fallback_query(url, prepared_query)
        if fallback is not None:
            fallback_url, fallback_query = fallback
            fallback_qs = urlencode({k: v for k, v in fallback_query.items() if v is not None})
            if fallback_qs:
                sep = "&" if "?" in fallback_url else "?"
                fallback_url_with_query = f"{fallback_url}{sep}{fallback_qs}"
            else:
                fallback_url_with_query = fallback_url
            if fallback_url_with_query != url:
                request_attempts.append((fallback_url_with_query, fallback_query))

    first_error: Exception | None = None
    last_error: Exception | None = None
    for attempt_url, attempt_query in request_attempts:
        req = Request(url=attempt_url, headers=headers, method="GET")
        try:
            with urlopen(req, timeout=config.timeout_seconds) as resp:
                content_type = resp.headers.get("Content-Type", "")
                body_bytes = resp.read()
                body_text = body_bytes.decode("utf-8", errors="replace")
        except HTTPError as exc:
            error_body = ""
            try:
                error_body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                error_body = str(exc)
            if exc.code == 429:
                retry_after_header = exc.headers.get("Retry-After") if exc.headers else None
                default_retry = 5 if source_key == "war" else max(15, int(min_interval))
                retry_after = _parse_retry_after_seconds(retry_after_header, default_seconds=default_retry)
                _SOURCE_BACKOFF_UNTIL[source_key] = time() + retry_after
            current_error = ValueError(
                f"Source '{source_key}' HTTP {exc.code}: {error_body[:500]}"
            )
            if first_error is None:
                first_error = current_error
            last_error = current_error
            continue
        except URLError as exc:
            current_error = ValueError(f"Source '{source_key}' network error: {exc}")
            if first_error is None:
                first_error = current_error
            last_error = current_error
            continue

        try:
            body_json = json.loads(body_text)
        except json.JSONDecodeError:
            current_error = ValueError(
                f"Source '{source_key}' returned non-JSON response. Content-Type={content_type}"
            )
            if first_error is None:
                first_error = current_error
            last_error = current_error
            continue

        response = {
            "source": source_key,
            "url": attempt_url,
            "content_type": content_type,
            "request_query": attempt_query,
            "payload": body_json,
        }
        _SOURCE_LAST_SUCCESS[source_key] = {
            "url": response["url"],
            "content_type": response["content_type"],
            "payload": response["payload"],
        }
        return response

    if first_error is not None:
        first_error_text = str(first_error)
        if (
            "HTTP 429" in first_error_text
            or "network error" in first_error_text.lower()
            or "non-JSON response" in first_error_text
        ):
            cached = _build_cached_response(source_key, prepared_query)
            if cached is not None:
                return cached
            return _build_empty_response(
                source_key,
                prepared_query,
                url=request_attempts[0][0] if request_attempts else None,
                warning=first_error_text,
            )
        raise first_error
    if last_error is not None:
        raise last_error

    raise ValueError(f"Source '{source_key}' failed without response")


def _fetch_zyte_payload(query: dict[str, Any] | None = None) -> dict[str, Any]:
    """
    Fetch items from Zyte Scrapy Cloud Collections API or Zyte Data API.

    Two modes (controlled by env vars):
      1. Scrapy Cloud Collections API (default)
         Requires: ZYTE_API_KEY + ZYTE_PROJECT_ID + ZYTE_COLLECTION_NAME
         Endpoint: GET https://storage.scrapinghub.com/collections/{project_id}/s/{collection}/items
         Returns JSON Lines of stored crawl items.

      2. Zyte Data API (extraction mode)
         Requires: ZYTE_API_KEY + ZYTE_EXTRACT_URLS (comma-separated list of target URLs)
         Endpoint: POST https://api.zyte.com/v1/extract
         Returns structured article/product/geo data extracted from each URL.

    Mode selection: if ZYTE_EXTRACT_URLS is non-empty, Data API is used;
    otherwise Scrapy Cloud Collections API is used.

    Both modes use HTTP Basic auth with the API key as username and an empty
    password, as documented at https://docs.zyte.com/scrapy-cloud/api.html
    """
    import base64
    from urllib.request import Request as _Request, urlopen as _urlopen
    from urllib.error import HTTPError as _HTTPError, URLError as _URLError

    api_key = _get_env("ZYTE_API_KEY", "")
    if not api_key:
        raise ValueError(
            "Zyte source requires ZYTE_API_KEY in .env. "
            "Obtain your key at https://app.zyte.com/ -> API Keys."
        )

    # Zyte auth: API key as username, empty password
    credentials = base64.b64encode(f"{api_key}:".encode()).decode()
    auth_header = f"Basic {credentials}"

    q = query or {}
    limit_n = max(1, min(500, int(q.get("limit", 50))))

    # ── Mode 2: Zyte Data API ────────────────────────────────────────────────
    extract_urls_raw = _get_env("ZYTE_EXTRACT_URLS", "")
    if extract_urls_raw:
        urls = [u.strip() for u in extract_urls_raw.split(",") if u.strip()]
        items: list[dict[str, Any]] = []
        for target_url in urls[:limit_n]:
            body_bytes = json.dumps({
                "url": target_url,
                "article": {},   # request article extraction
                "product": {},   # request product extraction
            }).encode("utf-8")
            req = _Request(
                url="https://api.zyte.com/v1/extract",
                data=body_bytes,
                method="POST",
                headers={
                    "Authorization": auth_header,
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
            try:
                with _urlopen(req, timeout=25) as resp:
                    extracted: dict[str, Any] = json.loads(
                        resp.read().decode("utf-8", errors="replace")
                    )
                extracted["_source_url"] = target_url
                extracted["_extraction_mode"] = "zyte_data_api"
                items.append(extracted)
            except Exception as exc:
                items.append({
                    "_source_url": target_url,
                    "_extraction_mode": "zyte_data_api",
                    "_error": str(exc),
                })
        return {"items": items, "mode": "data_api", "count": len(items)}

    # ── Mode 1: Scrapy Cloud Collections API ────────────────────────────────
    project_id = _get_env("ZYTE_PROJECT_ID", "")
    collection_name = _get_env("ZYTE_COLLECTION_NAME", "foundry_items")

    if not project_id:
        raise ValueError(
            "Zyte Collections API mode requires ZYTE_PROJECT_ID in .env. "
            "Alternatively set ZYTE_EXTRACT_URLS to use the Zyte Data API."
        )

    base_url = _get_env(
        "ZYTE_COLLECTIONS_URL",
        "https://storage.scrapinghub.com/collections",
    )
    endpoint = f"{base_url.rstrip('/')}/{project_id}/s/{collection_name}/items"
    qs_parts = [f"count={limit_n}", "meta=_key"]
    start_after = q.get("start_after", "")
    if start_after:
        qs_parts.append(f"startafter={start_after}")
    full_url = f"{endpoint}?{'&'.join(qs_parts)}"

    req = _Request(
        url=full_url,
        method="GET",
        headers={
            "Authorization": auth_header,
            "Accept": "application/x-jsonlines, application/json",
        },
    )
    try:
        with _urlopen(req, timeout=25) as resp:
            body_text = resp.read().decode("utf-8", errors="replace")
    except _HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:300]
        raise ValueError(
            f"Zyte Collections API returned HTTP {exc.code}: {detail}"
        ) from exc
    except _URLError as exc:
        raise ValueError(f"Zyte Collections API network error: {exc}") from exc

    # Collections API returns JSON Lines (one JSON object per line)
    items = []
    for line in body_text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            items.append(json.loads(line))
        except Exception:
            continue

    # Fallback: try parsing as a single JSON array / object
    if not items:
        try:
            parsed = json.loads(body_text)
            if isinstance(parsed, list):
                items = parsed
            elif isinstance(parsed, dict):
                items = parsed.get("items", [parsed])
        except Exception:
            pass

    return {
        "items": items,
        "mode": "scrapy_cloud_collections",
        "project_id": project_id,
        "collection": collection_name,
        "count": len(items),
    }


def _fetch_aisstream_payload(url: str, limit: int = 50) -> dict[str, Any]:
    """Receive a bounded batch of AIS messages from AISStream websocket."""
    try:
        import websocket  # type: ignore
    except Exception as exc:
        raise ValueError(
            "AISStream requires websocket-client package. Install with: pip install websocket-client"
        ) from exc

    api_key = _get_env("LIVE_MARITIME_API_KEY", "")
    if not api_key:
        raise ValueError("AISStream requires LIVE_MARITIME_API_KEY in .env")

    try:
        limit_n = int(limit)
    except Exception:
        limit_n = 50
    limit_n = max(1, min(500, limit_n))

    bbox_json = _get_env("LIVE_MARITIME_BBOXES_JSON", "")
    if bbox_json:
        try:
            bounding_boxes = json.loads(bbox_json)
        except Exception as exc:
            raise ValueError("LIVE_MARITIME_BBOXES_JSON is not valid JSON") from exc
    else:
        bounding_boxes = [[[-90.0, -180.0], [90.0, 180.0]]]

    msg_types = _get_env("LIVE_MARITIME_MESSAGE_TYPES", "PositionReport").split(",")
    msg_types = [m.strip() for m in msg_types if m.strip()]
    if not msg_types:
        msg_types = ["PositionReport"]

    subscribe_message = {
        "APIKey": api_key,
        "BoundingBoxes": bounding_boxes,
        "FilterMessageTypes": msg_types,
    }

    ws = None
    received: list[dict[str, Any]] = []
    start = time()
    hard_timeout = float(_get_env("LIVE_MARITIME_TIMEOUT_SEC", "18") or "18")

    try:
        ws = websocket.create_connection(url, timeout=10)
        ws.send(json.dumps(subscribe_message))

        while len(received) < limit_n and (time() - start) < hard_timeout:
            try:
                frame = ws.recv()
            except Exception:
                break

            try:
                data = json.loads(frame)
            except Exception:
                continue

            if isinstance(data, dict):
                received.append(data)
    except Exception as exc:
        raise ValueError(f"AISStream connection failed: {exc}") from exc
    finally:
        try:
            if ws is not None:
                ws.close()
        except Exception:
            pass

    return {
        "records": received,
        "source": "aisstream",
        "count": len(received),
    }


def _normalize_aviation(payload: Any, limit: int) -> list[dict[str, Any]]:
    states = payload.get("states", []) if isinstance(payload, dict) else []
    rows = []
    for state in states[:limit]:
        if not isinstance(state, list):
            continue
        rows.append(
            {
                "icao24": state[0] if len(state) > 0 else None,
                "callsign": state[1].strip() if len(state) > 1 and isinstance(state[1], str) else None,
                "origin_country": state[2] if len(state) > 2 else None,
                "longitude": state[5] if len(state) > 5 else None,
                "latitude": state[6] if len(state) > 6 else None,
                "altitude": state[7] if len(state) > 7 else None,
                "on_ground": state[8] if len(state) > 8 else None,
                "velocity": state[9] if len(state) > 9 else None,
                "raw": state,
            }
        )
    return rows


def _normalize_maritime(payload: Any, limit: int) -> list[dict[str, Any]]:
    if isinstance(payload, dict):
        if isinstance(payload.get("data"), list):
            items = payload["data"]
        elif isinstance(payload.get("records"), list):
            items = payload["records"]
        else:
            items = [payload]
    elif isinstance(payload, list):
        items = payload
    else:
        items = []

    out = []
    for item in items[:limit]:
        if not isinstance(item, dict):
            continue

        # AISStream websocket messages
        position_report = None
        metadata = item.get("MetaData") if isinstance(item.get("MetaData"), dict) else {}
        if isinstance(item.get("Message"), dict):
            position_report = item["Message"].get("PositionReport")
            if not metadata and isinstance(item["Message"].get("ShipStaticData"), dict):
                metadata = item["Message"].get("ShipStaticData", {})

        if isinstance(position_report, dict):
            out.append(
                {
                    "mmsi": position_report.get("UserID") or position_report.get("MMSI"),
                    "ship_name": metadata.get("ShipName") or metadata.get("Name"),
                    "latitude": position_report.get("Latitude"),
                    "longitude": position_report.get("Longitude"),
                    "speed": position_report.get("Sog") or position_report.get("Speed"),
                    "course": position_report.get("Cog") or position_report.get("Course"),
                    "status": position_report.get("NavigationalStatus"),
                    "raw": item,
                }
            )
            continue

        out.append(
            {
                "mmsi": item.get("mmsi") or item.get("MMSI") or item.get("vessel_id"),
                "ship_name": item.get("ship_name") or item.get("name") or item.get("vessel_name"),
                "latitude": item.get("lat") if item.get("lat") is not None else item.get("latitude"),
                "longitude": item.get("lon") if item.get("lon") is not None else item.get("longitude"),
                "speed": item.get("speed") or item.get("sog") or item.get("knots"),
                "course": item.get("course") or item.get("cog"),
                "status": item.get("status") or item.get("navigational_status"),
                "raw": item,
            }
        )
    return out


def _normalize_events(payload: Any, limit: int) -> list[dict[str, Any]]:
    features = payload.get("features", []) if isinstance(payload, dict) else []
    out = []
    for feat in features[:limit]:
        if not isinstance(feat, dict):
            continue
        props = feat.get("properties", {}) if isinstance(feat.get("properties"), dict) else {}
        geom = feat.get("geometry", {}) if isinstance(feat.get("geometry"), dict) else {}
        coords = geom.get("coordinates", []) if isinstance(geom.get("coordinates"), list) else []
        out.append(
            {
                "event_id_src": feat.get("id") or props.get("code"),
                "event_type": props.get("type") or payload.get("metadata", {}).get("title") if isinstance(payload, dict) else None,
                "timestamp": props.get("time"),
                "severity": props.get("alert") or props.get("mag"),
                "description": props.get("title") or props.get("place"),
                "longitude": coords[0] if len(coords) > 0 else None,
                "latitude": coords[1] if len(coords) > 1 else None,
                "raw": feat,
            }
        )
    return out


def _normalize_war(payload: Any, limit: int) -> list[dict[str, Any]]:
    events = payload.get("events", []) if isinstance(payload, dict) else []
    out = []
    for ev in events[:limit]:
        if not isinstance(ev, dict):
            continue

        lat = ev.get("ActionGeo_Lat")
        lon = ev.get("ActionGeo_Long")
        event_id = ev.get("GLOBALEVENTID")
        actor1 = ev.get("Actor1Name")
        actor2 = ev.get("Actor2Name")
        event_code = ev.get("EventCode")
        source_url = ev.get("SOURCEURL")

        desc_parts = [p for p in [actor1, actor2, event_code] if p]
        description = " | ".join(desc_parts) if desc_parts else "Conflict event"

        out.append(
            {
                "event_id_src": str(event_id) if event_id is not None else None,
                "event_type": "war_conflict",
                "timestamp": ev.get("DATEADDED") or ev.get("SQLDATE"),
                "severity": ev.get("GoldsteinScale") or ev.get("NumMentions"),
                "description": description,
                "latitude": lat,
                "longitude": lon,
                "source_url": source_url,
                "raw": ev,
            }
        )

    if out:
        return out[:limit]

    articles = payload.get("articles", []) if isinstance(payload, dict) else []
    for idx, article in enumerate(articles):
        if len(out) >= limit:
            break
        if not isinstance(article, dict):
            continue

        locations = article.get("locations") if isinstance(article.get("locations"), list) else []
        primary_location = None
        for loc in locations:
            if not isinstance(loc, dict):
                continue
            lat = loc.get("lat")
            lon = loc.get("lon")
            if lat is not None and lon is not None:
                primary_location = loc
                break

        if primary_location is None:
            continue

        article_id = article.get("url") or article.get("domain") or f"article_{idx}"
        title = article.get("title") or article.get("seendate") or "Conflict article"
        out.append(
            {
                "event_id_src": str(article_id),
                "event_type": "war_conflict_article",
                "timestamp": article.get("seendate"),
                "severity": article.get("tone"),
                "description": title,
                "latitude": primary_location.get("lat"),
                "longitude": primary_location.get("lon"),
                "source_url": article.get("url"),
                "raw": article,
            }
        )

    return out


def _normalize_zyte(payload: Any, limit: int) -> list[dict[str, Any]]:
    """
    Normalize Zyte-sourced items into Foundry's standard record format.

    Zyte items intentionally have no fixed schema — field combinations vary
    by spider and target site.  This is the primary contribution hook for the
    boundary detector: novel field combinations trigger extend / create /
    quarantine decisions that can be studied across crawl batches.

    Lat/lon are extracted opportunistically from a prioritised set of
    candidate field names and nested geo-dicts.  All remaining raw fields are
    preserved so fingerprinting can observe novel schema drift.
    """
    if isinstance(payload, dict):
        items = payload.get("items", [])
    elif isinstance(payload, list):
        items = payload
    else:
        items = []

    LAT_FIELDS = [
        "latitude", "lat", "geo_lat", "location_lat", "geopoint_lat",
        "coordinates_lat", "y",
    ]
    LON_FIELDS = [
        "longitude", "lon", "lng", "geo_lon", "location_lon", "geopoint_lon",
        "coordinates_lon", "x",
    ]
    GEO_CONTAINERS = ["geo", "location", "coordinates", "position", "geopoint"]

    def _coord(item: dict[str, Any], candidates: list[str]) -> float | None:
        for k in candidates:
            v = item.get(k)
            if v is not None:
                try:
                    return float(v)
                except (TypeError, ValueError):
                    pass
        for container in GEO_CONTAINERS:
            sub = item.get(container)
            if isinstance(sub, dict):
                short_keys = {c.split("_")[-1] for c in candidates}
                for k, v in sub.items():
                    if k in candidates or k in short_keys:
                        try:
                            return float(v)
                        except (TypeError, ValueError):
                            pass
        return None

    # Fields that are already mapped to named keys — skip in the overflow copy
    _MAPPED = {
        "_key", "id", "url", "_source_url", "title", "name", "headline",
        "description", "text", "articleBody", "timestamp", "datePublished",
        "date", "category", "type", "articleSection", "author", "byline",
        "_extraction_mode",
    } | set(LAT_FIELDS) | set(LON_FIELDS) | {c for c in GEO_CONTAINERS}

    out: list[dict[str, Any]] = []
    for item in items[:limit]:
        if not isinstance(item, dict):
            continue

        lat = _coord(item, LAT_FIELDS)
        lon = _coord(item, LON_FIELDS)

        record: dict[str, Any] = {
            "zyte_key": item.get("_key") or item.get("id"),
            "source_url": item.get("url") or item.get("_source_url"),
            "title": item.get("title") or item.get("name") or item.get("headline"),
            "description": (
                item.get("description") or item.get("text") or item.get("articleBody")
            ),
            "timestamp": (
                item.get("timestamp") or item.get("datePublished") or item.get("date")
            ),
            "category": (
                item.get("category") or item.get("type") or item.get("articleSection")
            ),
            "author": item.get("author") or item.get("byline"),
            "latitude": lat,
            "longitude": lon,
            "extraction_mode": item.get("_extraction_mode", "scrapy_cloud"),
            "raw": item,
        }
        # Preserve any unexpected / novel fields verbatim.  The boundary
        # detector fingerprints these to decide classify / extend / quarantine.
        for k, v in item.items():
            if k not in _MAPPED and not k.startswith("_") and v is not None:
                record[k] = v

        out.append(record)

    return out


def _normalize_satellites(payload: Any, limit: int) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict) and isinstance(payload.get("above"), list):
        items = payload.get("above", [])
    elif isinstance(payload, dict) and isinstance(payload.get("data"), list):
        items = payload.get("data", [])
    else:
        items = [payload] if isinstance(payload, dict) else []

    out = []
    for item in items[:limit]:
        if not isinstance(item, dict):
            continue

        sat_lat = item.get("satlat") or item.get("latitude")
        sat_lon = item.get("satlng") or item.get("longitude")
        sat_alt = item.get("satalt") or item.get("altitude")

        if sat_lat is None or sat_lon is None:
            computed = _compute_satellite_position_from_omm(item)
            if computed:
                sat_lat = computed.get("latitude")
                sat_lon = computed.get("longitude")
                sat_alt = computed.get("altitude_km")

        out.append(
            {
                "satellite_id": item.get("NORAD_CAT_ID") or item.get("satid") or item.get("id"),
                "name": item.get("OBJECT_NAME") or item.get("satname") or item.get("name"),
                "object_type": item.get("OBJECT_TYPE") or item.get("type"),
                "epoch": item.get("EPOCH") or item.get("epoch"),
                "latitude": sat_lat,
                "longitude": sat_lon,
                "altitude_km": sat_alt,
                "raw": item,
            }
        )
    return out


def _compute_satellite_position_from_omm(item: dict[str, Any]) -> dict[str, float] | None:
    """
    Compute current geodetic position from OMM-like fields.
    Returns latitude/longitude/altitude_km, or None if unavailable.
    """
    required_keys = {"MEAN_MOTION", "ECCENTRICITY", "INCLINATION", "RA_OF_ASC_NODE", "ARG_OF_PERICENTER", "MEAN_ANOMALY", "EPOCH"}
    if not required_keys.issubset(set(item.keys())):
        return None

    try:
        from skyfield.api import EarthSatellite, load
        ts = load.timescale()
        sat = EarthSatellite.from_omm(ts, item)
        geocentric = sat.at(ts.now())
        subpoint = geocentric.subpoint()
        return {
            "latitude": float(subpoint.latitude.degrees),
            "longitude": float(subpoint.longitude.degrees),
            "altitude_km": float(subpoint.elevation.km),
        }
    except Exception:
        return None


def normalize_live_payload(source: str, payload: Any, limit: int = 100) -> list[dict[str, Any]]:
    source_key = source.lower().strip()
    if source_key == "aviation":
        return _normalize_aviation(payload, limit)
    if source_key == "maritime":
        return _normalize_maritime(payload, limit)
    if source_key == "events":
        return _normalize_events(payload, limit)
    if source_key == "war":
        return _normalize_war(payload, limit)
    if source_key == "satellites":
        return _normalize_satellites(payload, limit)
    if source_key == "zyte":
        return _normalize_zyte(payload, limit)
    raise ValueError(f"Unsupported source '{source}'")


def list_live_sources() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for source_name, config in sorted(SOURCE_CONFIGS.items()):
        configured_url = _get_env(config.env_url, config.default_url)
        api_key_present = bool(_get_env(config.env_key, "")) if config.env_key else False
        rows.append(
            {
                "source": source_name,
                "url_env": config.env_url,
                "api_key_env": config.env_key,
                "api_key_header_env": config.env_key_header,
                "configured": bool(configured_url),
                "configured_url": configured_url,
                "api_key_present": api_key_present,
                "requires_api_key": bool(config.env_key),
            }
        )
    return rows
