from __future__ import annotations

from datetime import datetime
from typing import Any

from core.audit import write_ontology_change_event
from core.connections import MemgraphConnection, TimescaleConnection
from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy


def _safe_int(value: Any, default: int = 1) -> int:
    try:
        return int(value)
    except Exception:
        return default


def apply_rollback_for_event(event_id: str) -> dict[str, Any]:
    ts = TimescaleConnection()
    mg = MemgraphConnection()
    ts.ensure_schema()

    rows = ts.fetch(
        """
        SELECT event_id, event_type, entity_id, before_state, after_state, rolled_back
        FROM ontology_change_events
        WHERE event_id = %s
        LIMIT 1
        """,
        (event_id,),
    )
    if not rows:
        return {"applied": False, "reason": "event_not_found"}

    event = rows[0]
    if bool(event.get("rolled_back")):
        return {"applied": False, "reason": "already_rolled_back"}

    after_state = event.get("after_state") or {}
    if not isinstance(after_state, dict):
        after_state = {}

    rollback_plan = after_state.get("rollback_plan") or {}
    if not isinstance(rollback_plan, dict):
        rollback_plan = {}

    action = rollback_plan.get("action") or "delete_property"
    prop_id = rollback_plan.get("prop_id") or after_state.get("prop_id") or event.get("entity_id")
    class_id = rollback_plan.get("class_id") or after_state.get("class_id")
    version_before = _safe_int(rollback_plan.get("version_before"), default=1)

    if action == "delete_property" and prop_id:
        mg.execute(
            f"""
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            DETACH DELETE p
            """
        )
    else:
        return {"applied": False, "reason": "unsupported_action"}

    if class_id:
        mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_id}'}})
            SET c.version = {max(version_before, 1)},
                c.last_seen = '{datetime.utcnow().isoformat()}'
            """
        )

    ts.execute(
        "UPDATE ontology_change_events SET rolled_back = TRUE WHERE event_id = %s",
        (event_id,),
    )

    rollback_event_id = write_ontology_change_event(
        ts,
        event_type=ChangeEventType.SCHEMA_DRIFT,
        entity_id=str(class_id or prop_id),
        before_state={
            "rolled_back_event_id": event_id,
            "action": action,
        },
        after_state={
            "status": "rollback_applied",
            "prop_id": prop_id,
            "class_id": class_id,
            "reason": "rollback_integrity_gate",
            "source": "simulate_rollback",
            "confidence": 1.0,
        },
        severity=ChangeSeverity.WARNING,
        triggered_by=ChangeTriggeredBy.ROLLBACK,
    )

    return {
        "applied": True,
        "rolled_back_event_id": event_id,
        "rollback_event_id": rollback_event_id,
        "prop_id": prop_id,
        "class_id": class_id,
        "action": action,
    }
