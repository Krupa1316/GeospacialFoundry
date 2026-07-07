from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from boundary.embedding_store import get_all_class_embeddings
from core.connections import MemgraphConnection, QdrantConnection, TimescaleConnection
from core.governance import validate_provenance_completeness
from scripts.ingest_ais import run_ingestion
from scripts.seed_ontology import main as run_seed
from scripts.simulate_cascade import run_simulation as run_cascade_sim
from scripts.simulate_ghost import run_simulation as run_ghost_sim
from scripts.simulate_rollback import run_simulation as run_rollback_sim
from scripts.simulate_source_death import run_simulation as run_source_death_sim


def check_gate8() -> bool:
    ts = TimescaleConnection()
    mg = MemgraphConnection()
    rows = ts.fetch(
        """
        SELECT decision, overlap_scores, override_reason
        FROM class_boundary_decisions
        WHERE override_reason LIKE 'source=ais%'
        ORDER BY timestamp DESC
        LIMIT 1
        """
    )
    if not rows:
        return False
    decision = rows[0]["decision"]
    overlap_scores = rows[0]["overlap_scores"] or {}
    overlap_ok = isinstance(overlap_scores, dict) and len(overlap_scores.keys()) >= 4

    vessel = mg.fetch(
        """
        MATCH (c:ClassNode {canonical_name: 'vessel'})
        RETURN c.version AS version
        LIMIT 1
        """
    )
    vessel_ok = bool(vessel and int(vessel[0]["version"] or 1) >= 2)
    return decision in {"extend_existing", "create_new"} and overlap_ok and vessel_ok


def check_gate9() -> bool:
    ts = TimescaleConnection()
    qd = QdrantConnection()
    rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE event_type = %s
          AND after_state::text ILIKE %s
        """,
        ("class_deprecated", "%ghost_threshold%"),
    )
    event_ok = int(rows[0]["count"]) > 0

    from qdrant_client.models import FieldCondition, Filter, MatchValue

    points, _ = qd.get_client().scroll(
        collection_name="ontology_embeddings",
        scroll_filter=Filter(
            must=[
                FieldCondition(key="entity_type", match=MatchValue(value="class")),
                FieldCondition(key="name", match=MatchValue(value="GhostTestClass")),
            ]
        ),
        with_payload=True,
        with_vectors=False,
        limit=1,
    )
    return event_ok and len(points) == 0


def check_gate10() -> bool:
    ts = TimescaleConnection()
    died_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE event_type = %s AND severity = %s
        """,
        ("source_died", "critical"),
    )
    died_ok = int(died_rows[0]["count"]) > 0

    connector = ts.fetch(
        "SELECT status FROM connector_records WHERE name = %s LIMIT 1",
        ("OpenSky",),
    )
    recovered_ok = bool(connector and connector[0]["status"] == "alive")
    return died_ok and recovered_ok


def check_gate11() -> bool:
    ts = TimescaleConnection()
    mg = MemgraphConnection()

    warning_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE triggered_by = %s
          AND before_state::text ILIKE %s
        """,
        ("auto_inference", "%parent_schema_change%"),
    )
    warnings_ok = int(warning_rows[0]["count"]) >= 2

    before_after = mg.fetch(
        """
        MATCH (c:ClassNode)-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        WHERE c.name IN ['Aircraft', 'Vessel']
          AND toLower(coalesce(p.canonical_name, p.raw_name)) = 'latitude'
        RETURN c.name AS class_name, p.current_type AS current_type
        """
    )
    unchanged_ok = len(before_after) == 2 and all(row["current_type"] == "float" for row in before_after)
    return warnings_ok and unchanged_ok


def check_gate12() -> bool:
    mg = MemgraphConnection()
    embeddings = get_all_class_embeddings()
    embedded_ids = {str(item.get("class_id")) for item in embeddings}

    active = mg.fetch("MATCH (c:ClassNode {status: 'active'}) RETURN c.class_id AS class_id")
    ghosts = mg.fetch("MATCH (c:ClassNode {status: 'ghost'}) RETURN c.class_id AS class_id")

    active_ok = all(str(row["class_id"]) in embedded_ids for row in active)
    ghost_ok = all(str(row["class_id"]) not in embedded_ids for row in ghosts)
    return active_ok and ghost_ok


def check_gate13() -> bool:
    ts = TimescaleConnection()
    rows = ts.fetch("SELECT overlap_scores, confidence FROM class_boundary_decisions")
    if not rows:
        return False
    for row in rows:
        if float(row.get("confidence") or 0.0) <= 0.0:
            return False
        if not isinstance(row.get("overlap_scores"), dict):
            return False
    return True


def check_gate14() -> bool:
    mg = MemgraphConnection()
    class_count = mg.fetch("MATCH (c:ClassNode) RETURN count(c) AS count")
    if int(class_count[0]["count"]) < 6:
        return False

    aircraft = mg.fetch("MATCH (c:ClassNode {canonical_name: 'aircraft'}) RETURN c.observation_count AS obs")
    if not aircraft or int(aircraft[0]["obs"] or 0) <= 0:
        return False

    vessel = mg.fetch(
        """
        MATCH (c:ClassNode {canonical_name: 'vessel'})
        RETURN c.version AS version
        LIMIT 1
        """
    )
    if not vessel:
        return False
    vessel_ok = int(vessel[0]["version"] or 1) >= 2

    children = mg.fetch(
        """
        MATCH (child:ClassNode)-[:EXTENDS]->(parent:ClassNode {canonical_name: 'moving_object'})
        RETURN collect(child.canonical_name) AS children
        """
    )
    child_names = set(children[0]["children"]) if children else set()
    hierarchy_ok = {"aircraft", "vessel"}.issubset(child_names)

    return vessel_ok and hierarchy_ok and check_gate12()


def check_gate15(run_started_at: datetime) -> bool:
    ts = TimescaleConnection()
    summary = validate_provenance_completeness(
        timescale_conn=ts,
        since_utc=run_started_at,
        include_human=False,
    )
    print(
        "[gate15] provenance summary:",
        {
            "total_events": summary["total_events"],
            "complete_events": summary["complete_events"],
            "completeness_rate": summary["completeness_rate"],
        },
    )
    return bool(summary["passed"])


def check_gate16(run_started_at: datetime) -> bool:
    ts = TimescaleConnection()
    rows = ts.fetch(
        """
        SELECT COUNT(*) AS rolled_back_count
        FROM ontology_change_events
        WHERE rolled_back = TRUE
          AND timestamp >= %s
        """,
        (run_started_at,),
    )
    rollback_rows = ts.fetch(
        """
        SELECT COUNT(*) AS rollback_event_count
        FROM ontology_change_events
        WHERE triggered_by = %s
          AND after_state::text ILIKE %s
          AND timestamp >= %s
        """,
        ("rollback", "%rollback_applied%", run_started_at),
    )
    rolled_back_count = int(rows[0]["rolled_back_count"]) if rows else 0
    rollback_event_count = int(rollback_rows[0]["rollback_event_count"]) if rollback_rows else 0
    print(
        "[gate16] rollback summary:",
        {
            "rolled_back_count": rolled_back_count,
            "rollback_event_count": rollback_event_count,
        },
    )
    return rolled_back_count > 0 and rollback_event_count > 0


def run_all_gates() -> tuple[bool, list[tuple[str, str, bool]]]:
    print("[STAGE-3] Resetting baseline via seed_ontology...")
    run_seed()
    run_started_at = datetime.now(timezone.utc).replace(tzinfo=None)

    gates = [
        ("gate8", "AIS boundary decision", lambda: run_ingestion(max_records=20)[0], check_gate8),
        ("gate9", "Ghost class detection", lambda: run_ghost_sim()[0], check_gate9),
        ("gate10", "Source death detection", lambda: run_source_death_sim()[0], check_gate10),
        ("gate11", "Cascade warning", lambda: run_cascade_sim()[0], check_gate11),
        ("gate12", "Qdrant embedding integrity", None, check_gate12),
        ("gate13", "Boundary decision PostgreSQL log", None, check_gate13),
        ("gate14", "Full ontology state verification", None, check_gate14),
        ("gate15", "Provenance completeness", None, lambda: check_gate15(run_started_at)),
        ("gate16", "Rollback integrity", lambda: run_rollback_sim()[0], lambda: check_gate16(run_started_at)),
    ]

    results: list[tuple[str, str, bool]] = []
    for gate_id, name, runner, verifier in gates:
        print(f"\n[{gate_id}] {name}...")
        try:
            if runner is not None:
                runner_ok = bool(runner())
                if not runner_ok:
                    results.append((gate_id, name, False))
                    print(f"[{gate_id}] FAIL")
                    break
            verified = bool(verifier())
            results.append((gate_id, name, verified))
            print(f"[{gate_id}] {'PASS' if verified else 'FAIL'}")
            if not verified:
                break
        except Exception as exc:
            print(f"[{gate_id}] FAIL with exception: {exc}")
            results.append((gate_id, name, False))
            break

    all_ok = len(results) == len(gates) and all(ok for _, _, ok in results)
    return all_ok, results


def main():
    ok, results = run_all_gates()
    print("\n[STAGE-3] Gate summary")
    for gate_id, name, passed in results:
        print(f"- {gate_id} {name:<35} {'PASS' if passed else 'FAIL'}")

    if ok:
        print("[STAGE-3] ALL GATES PASSED")
        sys.exit(0)

    print("[STAGE-3] GATE RUN FAILED")
    sys.exit(1)


if __name__ == "__main__":
    main()
