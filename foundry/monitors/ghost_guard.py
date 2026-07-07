from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from boundary.embedding_store import rebuild_active_class_embeddings, remove_class_embedding, refresh_class_embedding
from core.audit import write_ontology_change_event
from core.connections import MemgraphConnection, TimescaleConnection
from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy


GHOST_THRESHOLDS = {
    "min_observations": 5,
    "observation_window_h": 24,
    "auto_generated_only": True,
}


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00").replace("+00:00", ""))
    except Exception:
        return None


def run_ghost_check() -> list[dict]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    ts.ensure_schema()

    rows = mg.fetch(
        """
        MATCH (c:ClassNode)
        WHERE c.status = 'active'
          AND c.is_auto_generated = true
        RETURN c.class_id AS class_id,
               c.name AS name,
               c.observation_count AS observation_count,
               c.first_seen AS first_seen,
               c.is_auto_generated AS is_auto_generated
        """
    )

    cutoff = datetime.utcnow() - timedelta(hours=GHOST_THRESHOLDS["observation_window_h"])
    ghosted: list[dict] = []

    for row in rows:
        first_seen = _parse_dt(row.get("first_seen"))
        if first_seen is None or first_seen > cutoff:
            continue
        observation_count = int(row.get("observation_count") or 0)
        if observation_count >= GHOST_THRESHOLDS["min_observations"]:
            continue

        mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{row['class_id']}'}})
            SET c.status = 'ghost',
                c.last_seen = '{datetime.utcnow().isoformat()}'
            """
        )
        write_ontology_change_event(
            ts,
            event_type=ChangeEventType.CLASS_DEPRECATED,
            entity_id=str(row["class_id"]),
            before_state={"status": "active"},
            after_state={
                "status": "ghost",
                "reason": "ghost_threshold",
                "observation_count": observation_count,
            },
            severity=ChangeSeverity.WARNING,
            triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
        )
        remove_class_embedding(str(row["class_id"]))
        ghosted.append(row)
        age_h = int((datetime.utcnow() - first_seen).total_seconds() // 3600)
        print(
            f"[GHOST GUARD] Ghosted: {row['name']} "
            f"(observations: {observation_count}, age: {age_h}h)"
        )

    return ghosted


def reactivate_ghost(class_id: UUID) -> None:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    ts.ensure_schema()

    rows = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        RETURN c.class_id AS class_id, c.name AS name, c.status AS status
        LIMIT 1
        """
    )
    if not rows:
        return

    mg.execute(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        SET c.status = 'active',
            c.last_seen = '{datetime.utcnow().isoformat()}'
        """
    )
    refresh_class_embedding(class_id)
    write_ontology_change_event(
        ts,
        event_type=ChangeEventType.CLASS_ADDED,
        entity_id=str(class_id),
        before_state={"status": rows[0].get("status")},
        after_state={"status": "active", "reason": "reactivated"},
        severity=ChangeSeverity.INFO,
        triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
    )
