"""
foundry/orchestration/flows.py
Stage 9: Prefect flows for background ingestion and automated checks.
Requires: pip install prefect
"""
from prefect import flow, task
import sys
import os
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from core.connections import MemgraphConnection, TimescaleConnection, QdrantConnection, MinioConnection
from core.pipeline import Stage2Pipeline
from connectors.ais import fetch_ais_batch
from core.timeseries import write_position, ensure_hypertables
from monitors.ghost_guard import run_ghost_check
from monitors.source_monitor import check_all_connectors
from datetime import datetime, timezone

# ─────────────────────────────────────────────────────────────────────────────
# Tasks (Retriable atomic units of work)
# ─────────────────────────────────────────────────────────────────────────────

@task(retries=3, retry_delay_seconds=5)
def fetch_telemetry_batch(connector_name: str, count: int) -> list[dict]:
    """Fetch real-time data from an external connector."""
    if connector_name == "ais_static":
        return fetch_ais_batch(max_records=count)
    return []

@task
def process_ontology_mutations(records: list[dict], source_name: str) -> dict:
    """Classify records, expand ontology if needed, or quarantine anomalies."""
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    qd = QdrantConnection()
    mio = MinioConnection()
    
    pipeline = Stage2Pipeline(mg=mg, ts=ts, qd=qd, mio=mio)
    
    processed = 0
    rescued = 0
    conflicts = 0
    
    for rec in records:
        summary = pipeline.process_record(record=rec, class_name="Vessel", source_name=source_name)
        processed += summary.get("processed_fields", 0)
        rescued += summary.get("rescued", 0)
        conflicts += summary.get("conflicts", 0)
        
    return {
        "processed": processed,
        "rescued": rescued,
        "conflicts": conflicts
    }

@task
def persist_time_series_positions(records: list[dict], domain: str, class_name: str) -> int:
    """Write verified timeseries/spatiotemporal data to PostGIS hypertables."""
    ts = TimescaleConnection()
    ensure_hypertables(ts)
    
    written = 0
    for rec in records:
        lat = rec.get("latitude")
        lon = rec.get("longitude")
        if lat is None or lon is None:
            continue
            
        props = {k: v for k, v in rec.items() if k not in ("latitude", "longitude", "mmsi", "ship_name")}
        
        ts_val = datetime.now(timezone.utc)
        if rec.get("timestamp"):
            try:
                ts_val = datetime.fromtimestamp(int(rec["timestamp"]), tz=timezone.utc)
            except (ValueError, TypeError):
                pass
                
        write_position(
            ts=ts,
            domain=domain,
            entity_id=rec.get("mmsi", "unknown"),
            class_name=class_name,
            lat=float(lat),
            lon=float(lon),
            properties=props,
            timestamp=ts_val,
        )
        written += 1
    return written

@task
def run_governance_monitors() -> dict:
    """Execute Ghost Guard and Source Death monitors."""
    ghosted = run_ghost_check()
    dead_sources = check_all_connectors()
    return {
        "ghost_classes_detected": len(ghosted),
        "dead_sources_detected": len(dead_sources)
    }

# ─────────────────────────────────────────────────────────────────────────────
# Flows (DAG orchestrations)
# ─────────────────────────────────────────────────────────────────────────────

@flow(name="Ingest AIS Telemetry", description="Continuous semantic pipeline for maritime tracking")
def run_ais_ingestion_flow(record_count: int = 10, source_name: str = "ais_orchestrated"):
    """
    1. Fetches AIS data
    2. Runs through boundary classifier (expands ontology automatically if new field type)
    3. Commits geographical positions to TSDB
    """
    records = fetch_telemetry_batch("ais_static", record_count)
    
    if records:
        # Step A: Evolve the schema (Memgraph + Graph processing)
        ontology_stats = process_ontology_mutations(records, source_name)
        
        # Step B: Record the fast-moving observation data (TimescaleDB)
        written = persist_time_series_positions(records, domain="maritime", class_name="Vessel")
        
        return {
            "records_fetched": len(records),
            "ontology_stats": ontology_stats,
            "positions_written": written
        }
    return {"status": "no_data"}

@flow(name="Background System Maintenance", description="Runs scheduled guard checks")
def maintenance_flow():
    """Validates the health of connections and depreciates unused generated schema classes."""
    return run_governance_monitors()

if __name__ == "__main__":
    print("[PREFECT] Running test ingestion flow...")
    result = run_ais_ingestion_flow(record_count=15)
    print(f"[PREFECT] Result: {result}")
    
    print("\n[PREFECT] Running maintenance flow...")
    maintenance = maintenance_flow()
    print(f"[PREFECT] Result: {maintenance}")
