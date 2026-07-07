from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy


def _build_provenance_meta(
    event_type: ChangeEventType,
    severity: ChangeSeverity,
    triggered_by: ChangeTriggeredBy,
    before_payload: dict[str, Any],
    after_payload: dict[str, Any],
) -> dict[str, Any]:
    source = after_payload.get("source") or before_payload.get("source") or "unknown"
    reason = after_payload.get("reason") or before_payload.get("reason") or "unspecified"
    confidence = after_payload.get("confidence")
    if confidence is None:
        confidence = before_payload.get("confidence")
    return {
        "timestamp": datetime.utcnow().isoformat(),
        "event_type": event_type.value,
        "severity": severity.value,
        "triggered_by": triggered_by.value,
        "source": source,
        "reason": reason,
        "confidence": confidence,
    }


def write_ontology_change_event(
    timescale_conn,
    event_type: ChangeEventType,
    entity_id: UUID | str,
    before_state: dict[str, Any] | None = None,
    after_state: dict[str, Any] | None = None,
    severity: ChangeSeverity = ChangeSeverity.INFO,
    triggered_by: ChangeTriggeredBy = ChangeTriggeredBy.CONNECTOR_EVENT,
) -> str:
    event_id = str(uuid4())
    before_payload = before_state or {}
    after_payload = after_state or {}
    provenance = _build_provenance_meta(
        event_type=event_type,
        severity=severity,
        triggered_by=triggered_by,
        before_payload=before_payload,
        after_payload=after_payload,
    )
    before_payload = dict(before_payload)
    after_payload = dict(after_payload)
    before_payload.setdefault("_provenance", provenance)
    after_payload.setdefault("_provenance", provenance)
    timescale_conn.execute(
        """
        INSERT INTO ontology_change_events
            (event_id, event_type, entity_id, timestamp, severity,
             before_state, after_state, triggered_by, rolled_back)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event_id,
            event_type.value,
            str(entity_id),
            datetime.utcnow(),
            severity.value,
            json.dumps(before_payload),
            json.dumps(after_payload),
            triggered_by.value,
            False,
        ),
    )
    return event_id


def count_events(timescale_conn, event_type: ChangeEventType) -> int:
    rows = timescale_conn.fetch(
        "SELECT COUNT(*) AS count FROM ontology_change_events WHERE event_type = %s",
        (event_type.value,),
    )
    if not rows:
        return 0
    return int(rows[0]["count"])
