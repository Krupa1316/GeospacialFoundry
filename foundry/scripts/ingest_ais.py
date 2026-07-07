from __future__ import annotations

import os
import sys
from uuid import UUID

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from boundary.detector import make_boundary_decision
from boundary.embedding_store import rebuild_active_class_embeddings
from connectors.ais import fetch_ais_batch
from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, QdrantConnection, TimescaleConnection
from core.enums import BoundaryDecision
from core.pipeline import Stage2Pipeline
from monitors.ghost_guard import run_ghost_check
from monitors.source_monitor import check_all_connectors, ensure_connector_record, update_connector_pull


def _class_name_from_id(class_id: str | None) -> str | None:
    if not class_id:
        return None
    mg = MemgraphConnection()
    rows = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        RETURN c.name AS name
        LIMIT 1
        """
    )
    return rows[0]["name"] if rows else None


def run_ingestion(max_records: int = 20) -> tuple[bool, dict]:
    print(f"[FOUNDRY] Fetching AIS batch ({max_records} records)...")
    records = fetch_ais_batch(max_records=max_records)
    if not records:
        return False, {"reason": "no_ais_records"}

    ts = TimescaleConnection()
    qd = QdrantConnection()
    ts.ensure_schema()
    qd.ensure_collection()
    rebuild_active_class_embeddings()

    opensky_connector_id = ensure_connector_record(
        name="OpenSky",
        endpoint="https://opensky-network.org/api/states/all",
        classes_fed=["Aircraft", "MovingObject"],
        stale_threshold_mins=30,
    )
    ais_connector_id = ensure_connector_record(
        name="AIS",
        endpoint="static://ais-sample",
        classes_fed=["Vessel", "MovingObject"],
        stale_threshold_mins=30,
    )

    print("[FOUNDRY] Running boundary detection on AIS source...")
    classifier = Stage2Classifier()
    first_record = records[0]
    fingerprints = [classifier.classify_field(field, value) for field, value in first_record.items()]

    decision = make_boundary_decision(
        fingerprints=fingerprints,
        connector_id=UUID(ais_connector_id),
        source_name="ais",
        incoming_record=first_record,
    )

    target_class_name = _class_name_from_id(str(decision.target_class_id) if decision.target_class_id else None)
    if decision.decision == BoundaryDecision.EXTEND_EXISTING and target_class_name:
        ingest_class_name = target_class_name
    elif decision.decision == BoundaryDecision.CREATE_NEW and target_class_name:
        ingest_class_name = target_class_name
    else:
        ingest_class_name = "Vessel"

    pipeline = Stage2Pipeline()
    print(f"\n[FOUNDRY] Processing {len(records)} AIS records through pipeline...")
    total_fields = 0
    total_write = 0
    total_rescue = 0
    total_flag = 0

    for record in records:
        summary = pipeline.process_record(record, class_name=ingest_class_name, source_name="ais")
        total_fields += int(summary.get("processed_fields", 0))
        total_write += int(summary.get("written_properties", 0))
        total_rescue += int(summary.get("rescued", 0))
        total_flag += int(summary.get("conflicts", 0))

    opensky_heartbeat = {
        "icao24": "stage3hb",
        "callsign": "HB100",
        "latitude": 41.0,
        "longitude": -72.0,
        "altitude": 32000.0,
        "velocity": 230.0,
        "on_ground": False,
        "origin_country": "US",
    }
    _ = pipeline.process_record(opensky_heartbeat, class_name="Aircraft", source_name="opensky")

    update_connector_pull(UUID(ais_connector_id))
    update_connector_pull(UUID(opensky_connector_id))

    ghosted = run_ghost_check()
    dead_connectors = check_all_connectors()

    print("\n[FOUNDRY] Processing summary:")
    print(f"  Records processed : {len(records)}")
    print(f"  Fields processed  : {total_fields}")
    print(f"  WRITE             : {total_write}")
    print(f"  RESCUE            : {total_rescue}")
    print(f"  FLAG              : {total_flag}")
    if ghosted:
        print(f"[GHOST GUARD] Checked classes. Ghost candidates: {len(ghosted)}")
    else:
        print("[GHOST GUARD] Checked classes. No ghost candidates yet.")
    if dead_connectors:
        print(f"[SOURCE MONITOR] Dead connectors: {len(dead_connectors)}")
    else:
        print("[SOURCE MONITOR] All connectors alive.")
    print("\n[FOUNDRY] Stage 3 ingestion complete.")

    ok = decision.decision in {BoundaryDecision.EXTEND_EXISTING, BoundaryDecision.CREATE_NEW}
    details = {
        "decision": decision.decision.value,
        "confidence": decision.confidence,
        "target_class_id": str(decision.target_class_id) if decision.target_class_id else None,
        "target_class_name": target_class_name,
        "records_processed": len(records),
        "fields_processed": total_fields,
        "write": total_write,
        "rescue": total_rescue,
        "flag": total_flag,
    }
    return ok, details


def main():
    try:
        ok, details = run_ingestion(max_records=20)
        print("[INGEST-AIS] details:", details)
        sys.exit(0 if ok else 1)
    except Exception as exc:
        print(f"[INGEST-AIS] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
