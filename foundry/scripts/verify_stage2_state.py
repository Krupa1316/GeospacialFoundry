"""
Checks expected Stage 2 ontology state after gates pass.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MemgraphConnection, TimescaleConnection


def verify() -> tuple[bool, dict]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()

    aircraft_rows = mg.fetch(
        """
        MATCH (c:ClassNode {canonical_name: 'aircraft'})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN c.class_id AS class_id,
               count(p) AS prop_count,
               count(CASE WHEN p.semantic_tag IS NOT NULL AND p.semantic_tag <> 'unknown' THEN 1 END) AS semantic_count,
               count(CASE WHEN p.confidence IS NOT NULL THEN 1 END) AS confidence_count,
               count(CASE WHEN p.paired_with_prop_id IS NOT NULL THEN 1 END) AS paired_count
        """
    )
    if not aircraft_rows:
        return False, {"reason": "Aircraft class not found"}

    row = aircraft_rows[0]
    event_rows = ts.fetch(
        "SELECT COUNT(*) AS count FROM ontology_change_events"
    )
    event_count = int(event_rows[0]["count"]) if event_rows else 0

    checks = {
        "prop_count": int(row["prop_count"]),
        "semantic_count": int(row["semantic_count"]),
        "confidence_count": int(row["confidence_count"]),
        "paired_count": int(row["paired_count"]),
        "event_count": event_count,
    }
    passed = (
        checks["prop_count"] >= 8
        and checks["semantic_count"] >= 6
        and checks["confidence_count"] >= 8
        and checks["paired_count"] >= 2
        and checks["event_count"] > 0
    )
    return passed, checks


def main():
    try:
        passed, details = verify()
        print("[VERIFY-STAGE2] details:", details)
        if passed:
            print("[VERIFY-STAGE2] PASS")
            sys.exit(0)
        print("[VERIFY-STAGE2] FAIL")
        sys.exit(1)
    except Exception as exc:
        print(f"[VERIFY-STAGE2] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
