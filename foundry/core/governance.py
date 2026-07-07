from __future__ import annotations

from datetime import datetime
from typing import Any

from core.connections import TimescaleConnection


REQUIRED_PROVENANCE_FIELDS = {
    "timestamp",
    "event_type",
    "severity",
    "triggered_by",
    "source",
    "reason",
    "confidence",
}


def _extract_provenance(row: dict[str, Any]) -> dict[str, Any]:
    after_state = row.get("after_state")
    before_state = row.get("before_state")

    if isinstance(after_state, dict) and isinstance(after_state.get("_provenance"), dict):
        return after_state["_provenance"]
    if isinstance(before_state, dict) and isinstance(before_state.get("_provenance"), dict):
        return before_state["_provenance"]
    return {}


def validate_provenance_completeness(
    timescale_conn: TimescaleConnection,
    since_utc: datetime,
    include_human: bool = False,
) -> dict[str, Any]:
    params: list[Any] = [since_utc]
    trigger_clause = ""
    if not include_human:
        trigger_clause = "AND triggered_by <> %s"
        params.append("human")

    rows = timescale_conn.fetch(
        f"""
        SELECT event_id, event_type, severity, triggered_by, before_state, after_state, timestamp
        FROM ontology_change_events
        WHERE timestamp >= %s
        {trigger_clause}
        ORDER BY timestamp DESC
        """,
        tuple(params),
    )

    if not rows:
        return {
            "passed": True,
            "total_events": 0,
            "complete_events": 0,
            "completeness_rate": 1.0,
            "incomplete_events": [],
            "required_fields": sorted(REQUIRED_PROVENANCE_FIELDS),
        }

    incomplete_events: list[dict[str, Any]] = []
    complete_count = 0
    for row in rows:
        provenance = _extract_provenance(row)
        missing = [field for field in REQUIRED_PROVENANCE_FIELDS if field not in provenance]
        if missing:
            incomplete_events.append(
                {
                    "event_id": str(row.get("event_id")),
                    "event_type": row.get("event_type"),
                    "missing_fields": missing,
                }
            )
            continue
        complete_count += 1

    total = len(rows)
    completeness_rate = complete_count / float(total)
    return {
        "passed": len(incomplete_events) == 0,
        "total_events": total,
        "complete_events": complete_count,
        "completeness_rate": round(completeness_rate, 4),
        "incomplete_events": incomplete_events,
        "required_fields": sorted(REQUIRED_PROVENANCE_FIELDS),
    }
