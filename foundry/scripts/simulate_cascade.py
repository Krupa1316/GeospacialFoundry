from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MemgraphConnection, TimescaleConnection
from monitors.cascade_guard import check_cascade


def run_simulation() -> tuple[bool, dict]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    ts.ensure_schema()

    parent_rows = mg.fetch(
        """
        MATCH (c:ClassNode {canonical_name: 'moving_object'})
        RETURN c.class_id AS class_id, c.name AS name
        LIMIT 1
        """
    )
    if not parent_rows:
        return False, {"reason": "moving_object_not_found"}
    parent_id = parent_rows[0]["class_id"]

    def _child_state(class_name: str):
        rows = mg.fetch(
            f"""
            MATCH (c:ClassNode)-[:HAS_PROPERTY]->(p:PropertyDescriptor)
            WHERE toLower(c.name) = toLower('{class_name}')
              AND toLower(coalesce(p.canonical_name, p.raw_name)) = 'latitude'
            RETURN p.current_type AS current_type,
                   p.conflict_status AS conflict_status,
                   p.rescue_bucket AS rescue_bucket
            LIMIT 1
            """
        )
        return rows[0] if rows else None

    aircraft_before = _child_state("Aircraft")
    vessel_before = _child_state("Vessel")

    print("[SIMULATE] Injecting type conflict on MovingObject (parent class)...")
    event_ids = check_cascade(
        changed_class_id=parent_id,
        change_event={"after_state": {"field": "latitude"}},
    )

    aircraft_after = _child_state("Aircraft")
    vessel_after = _child_state("Vessel")
    unchanged_ok = aircraft_before == aircraft_after and vessel_before == vessel_after

    warning_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE event_type = %s
          AND severity = %s
          AND triggered_by = %s
          AND before_state::text ILIKE %s
        """,
        ("type_conflict", "warning", "auto_inference", "%parent_schema_change%"),
    )
    warning_ok = int(warning_rows[0]["count"]) >= 2

    propagate_rows = mg.fetch(
        """
        MATCH (:ClassNode)-[r]->(:ClassNode)
        WHERE r.propagate_changes IS NOT NULL
        RETURN count(CASE WHEN r.propagate_changes = true THEN 1 ELSE NULL END) AS bad_count
        """
    )
    propagate_ok = int(propagate_rows[0]["bad_count"]) == 0

    passed = len(event_ids) >= 2 and warning_ok and unchanged_ok and propagate_ok
    return passed, {
        "cascade_events": len(event_ids),
        "warning_ok": warning_ok,
        "unchanged_ok": unchanged_ok,
        "propagate_ok": propagate_ok,
    }


def main():
    try:
        ok, details = run_simulation()
        print("[SIMULATE-CASCADE] details:", details)
        sys.exit(0 if ok else 1)
    except Exception as exc:
        print(f"[SIMULATE-CASCADE] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
