from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from boundary.embedding_store import remove_class_embedding
from boundary.detector import create_class
from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, QdrantConnection, TimescaleConnection
from monitors.ghost_guard import run_ghost_check


def run_simulation() -> tuple[bool, dict]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    qd = QdrantConnection()
    ts.ensure_schema()
    qd.ensure_collection()

    classifier = Stage2Classifier()
    seed_record = {
        "ghost_field_a": "alpha",
        "ghost_field_b": 42,
    }
    fingerprints = [classifier.classify_field(field, value) for field, value in seed_record.items()]
    ghost_class = create_class(fingerprints, source_name="ghost_test_class", parent_id=None)
    class_id = str(ghost_class.class_id)

    old_seen = (datetime.utcnow() - timedelta(hours=25)).isoformat()
    mg.execute(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        SET c.name = 'GhostTestClass',
            c.canonical_name = 'ghost_test_class',
            c.is_auto_generated = true,
            c.status = 'active',
            c.observation_count = 2,
            c.first_seen = '{old_seen}',
            c.last_seen = '{old_seen}'
        """
    )
    print("[SIMULATE] Created GhostTestClass (auto_generated=True, observations=2, age=25h)")

    ghosted = run_ghost_check()

    status_rows = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        RETURN c.status AS status
        LIMIT 1
        """
    )
    status_ok = bool(status_rows and status_rows[0]["status"] == "ghost")

    event_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE event_type = %s
          AND severity = %s
          AND after_state::text ILIKE %s
        """,
        ("class_deprecated", "warning", "%ghost_threshold%"),
    )
    event_ok = int(event_rows[0]["count"]) > 0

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
        limit=5,
    )
    embedding_ok = len(points) == 0

    mg.execute(f"MATCH (c:ClassNode {{class_id: '{class_id}'}}) DETACH DELETE c")
    remove_class_embedding(class_id)
    print("[SIMULATE] Cleaned up GhostTestClass.")

    passed = status_ok and event_ok and embedding_ok and any(r["class_id"] == class_id for r in ghosted)
    return passed, {
        "status_ok": status_ok,
        "event_ok": event_ok,
        "embedding_ok": embedding_ok,
        "ghosted_count": len(ghosted),
    }


def main():
    try:
        ok, details = run_simulation()
        print("[SIMULATE-GHOST] details:", details)
        sys.exit(0 if ok else 1)
    except Exception as exc:
        print(f"[SIMULATE-GHOST] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
