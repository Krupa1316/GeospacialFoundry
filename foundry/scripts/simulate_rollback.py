from __future__ import annotations

import os
import sys
from datetime import datetime
from uuid import uuid4

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from boundary.embedding_store import refresh_class_embedding
from core.audit import write_ontology_change_event
from core.connections import MemgraphConnection, TimescaleConnection
from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy
from core.rollback import apply_rollback_for_event


def run_simulation() -> tuple[bool, dict]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    ts.ensure_schema()

    class_rows = mg.fetch(
        """
        MATCH (c:ClassNode {canonical_name: 'vessel'})
        RETURN c.class_id AS class_id, c.version AS version
        LIMIT 1
        """
    )
    if not class_rows:
        return False, {"reason": "vessel_class_not_found"}

    class_id = str(class_rows[0]["class_id"])
    version_before = int(class_rows[0].get("version") or 1)

    prop_rows_before = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN count(p) AS count
        """
    )
    prop_count_before = int(prop_rows_before[0]["count"])

    temp_prop_id = str(uuid4())
    temp_raw = f"rollback_temp_{uuid4().hex[:8]}"
    now = datetime.utcnow().isoformat()

    mg.execute(
        f"""
        CREATE (p:PropertyDescriptor {{
            prop_id: '{temp_prop_id}',
            raw_name: '{temp_raw}',
            class_id: '{class_id}',
            canonical_name: '{temp_raw}',
            semantic_tag: 'attribute.temp',
            current_type: 'string',
            conflict_status: 'clean',
            resolution_strategy: null,
            structure_type: 'scalar',
            rescue_bucket: false,
            null_rate: 0.0,
            frequency: 1.0,
            confidence: 0.99,
            classifier_tier: 'rule',
            paired_raw_name: null,
            paired_with_prop_id: null,
            source_connector_id: null,
            first_seen: '{now}',
            last_seen: '{now}',
            disappearance_count: 0
        }})
        """
    )
    mg.execute(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        MATCH (p:PropertyDescriptor {{prop_id: '{temp_prop_id}'}})
        MERGE (c)-[:HAS_PROPERTY]->(p)
        """
    )
    mg.execute(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        SET c.version = coalesce(c.version, 1) + 1,
            c.last_seen = '{now}'
        """
    )

    event_id = write_ontology_change_event(
        ts,
        event_type=ChangeEventType.PROP_ADDED,
        entity_id=temp_prop_id,
        before_state={
            "class_id": class_id,
            "prop_count": prop_count_before,
            "version": version_before,
            "source": "simulate_rollback",
            "reason": "inject_bad_extension",
            "confidence": 1.0,
        },
        after_state={
            "class_id": class_id,
            "prop_id": temp_prop_id,
            "field": temp_raw,
            "version": version_before + 1,
            "source": "simulate_rollback",
            "reason": "inject_bad_extension",
            "confidence": 1.0,
            "rollback_plan": {
                "action": "delete_property",
                "class_id": class_id,
                "prop_id": temp_prop_id,
                "version_before": version_before,
            },
        },
        severity=ChangeSeverity.WARNING,
        triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
    )

    rollback = apply_rollback_for_event(event_id)
    refresh_class_embedding(class_id)

    prop_rows_after = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN count(p) AS count
        """
    )
    prop_count_after = int(prop_rows_after[0]["count"])

    class_rows_after = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        RETURN c.version AS version
        LIMIT 1
        """
    )
    version_after = int(class_rows_after[0].get("version") or 1)

    temp_exists = mg.fetch(
        f"""
        MATCH (p:PropertyDescriptor {{prop_id: '{temp_prop_id}'}})
        RETURN count(p) AS count
        """
    )
    temp_deleted = int(temp_exists[0]["count"]) == 0

    rolled_back_rows = ts.fetch(
        "SELECT rolled_back FROM ontology_change_events WHERE event_id = %s LIMIT 1",
        (event_id,),
    )
    rolled_back_flag = bool(rolled_back_rows and rolled_back_rows[0]["rolled_back"])

    rollback_event_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE triggered_by = %s
          AND after_state::text ILIKE %s
        """,
        ("rollback", "%rollback_applied%"),
    )
    rollback_event_ok = int(rollback_event_rows[0]["count"]) > 0

    passed = (
        bool(rollback.get("applied"))
        and temp_deleted
        and prop_count_before == prop_count_after
        and version_before == version_after
        and rolled_back_flag
        and rollback_event_ok
    )

    return passed, {
        "rollback_applied": bool(rollback.get("applied")),
        "temp_deleted": temp_deleted,
        "prop_count_before": prop_count_before,
        "prop_count_after": prop_count_after,
        "version_before": version_before,
        "version_after": version_after,
        "rolled_back_flag": rolled_back_flag,
        "rollback_event_ok": rollback_event_ok,
    }


def main():
    try:
        ok, details = run_simulation()
        print("[SIMULATE-ROLLBACK] details:", details)
        sys.exit(0 if ok else 1)
    except Exception as exc:
        print(f"[SIMULATE-ROLLBACK] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
