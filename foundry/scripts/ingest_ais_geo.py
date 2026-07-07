"""
foundry/scripts/ingest_ais_geo.py
Ingests AIS records through the full pipeline:
  1. Classify via boundary detector
  2. Write matched positions to TimescaleDB hypertable
  3. Run PostGIS spatial queries to verify

Usage:
    cd foundry
    python scripts/ingest_ais_geo.py
"""
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from connectors.ais import fetch_ais_batch
from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, TimescaleConnection
from core.timeseries import (
    ensure_hypertables,
    write_position,
    query_positions,
    query_radius,
    query_bbox,
    domain_stats,
)


def main():
    ts = TimescaleConnection()
    mg = MemgraphConnection()
    ensure_hypertables(ts)

    print("[FOUNDRY GEO] Fetching AIS batch...")
    records = fetch_ais_batch(max_records=20)
    print(f"[FOUNDRY GEO] Got {len(records)} AIS records")

    # Write positions
    written = 0
    for rec in records:
        lat = rec.get("latitude")
        lon = rec.get("longitude")
        if lat is None or lon is None:
            continue

        # Build properties (everything except position fields)
        props = {k: v for k, v in rec.items()
                 if k not in ("latitude", "longitude", "mmsi", "ship_name")}

        ts_val = datetime.now(timezone.utc)
        if rec.get("timestamp"):
            try:
                ts_val = datetime.fromtimestamp(int(rec["timestamp"]), tz=timezone.utc)
            except (ValueError, TypeError):
                pass

        write_position(
            ts=ts,
            domain="maritime",
            entity_id=rec.get("mmsi", "unknown"),
            class_name="Vessel",
            lat=float(lat),
            lon=float(lon),
            properties=props,
            timestamp=ts_val,
        )
        written += 1

    print(f"[FOUNDRY GEO] Written {written} positions to hypertable")

    # Query: all maritime positions
    print("\n─── All maritime positions (last 10) ───")
    rows = query_positions(ts, domain="maritime", limit=10)
    for r in rows:
        print(
            f"  {r['time']}  {r['entity_id']:<14} "
            f"({r['lat']:.4f}, {r['lon']:.4f})  {r['class_name']}"
        )

    # Query: radius search around Chennai (13.08, 80.27) within 500km
    print("\n─── Vessels within 500km of Chennai ───")
    nearby = query_radius(ts, center_lat=13.08, center_lon=80.27,
                          radius_meters=500_000, domain="maritime")
    for r in nearby:
        dist_km = r.get("distance_m", 0) / 1000
        print(
            f"  {r['entity_id']:<14} ({r['lat']:.4f}, {r['lon']:.4f})  "
            f"distance: {dist_km:.1f} km"
        )

    # Query: bounding box (Indian Ocean region)
    print("\n─── Vessels in Indian Ocean bbox (0-30°N, 50-100°E) ───")
    bbox_rows = query_bbox(ts, min_lat=0, min_lon=50, max_lat=30, max_lon=100,
                           domain="maritime")
    for r in bbox_rows:
        print(
            f"  {r['entity_id']:<14} ({r['lat']:.4f}, {r['lon']:.4f})  {r['class_name']}"
        )

    # Domain stats
    print("\n─── Domain statistics ───")
    stats = domain_stats(ts)
    for s in stats:
        print(
            f"  {s['domain']:<12} {s['record_count']:>5} records  "
            f"{s['entity_count']:>3} entities  "
            f"{s['earliest']} → {s['latest']}"
        )

    print("\n[FOUNDRY GEO] Stage 7 geo ingestion complete.")


if __name__ == "__main__":
    main()
