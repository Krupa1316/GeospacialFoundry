from __future__ import annotations

from typing import Any

from core.audit import write_ontology_change_event
from core.connections import MinioConnection, TimescaleConnection
from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy
from core.rescue import write_rescue_object


def flag_merge_candidate(
    existing_class: dict[str, Any],
    incoming_fingerprints: list,
    overlap_score: float,
    source_name: str,
    incoming_record: dict[str, Any] | None = None,
) -> None:
    ts = TimescaleConnection()
    mio = MinioConnection()
    ts.ensure_schema()
    mio.ensure_bucket()

    before_state = {"existing_class": existing_class.get("name")}
    after_state = {
        "overlap_score": overlap_score,
        "status": "pending_human_review",
        "source": source_name,
        "fingerprints": [fp.raw_field for fp in incoming_fingerprints],
    }
    write_ontology_change_event(
        ts,
        event_type=ChangeEventType.CLASS_MERGED,
        entity_id=str(existing_class.get("class_id")),
        before_state=before_state,
        after_state=after_state,
        severity=ChangeSeverity.WARNING,
        triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
    )

    if incoming_record:
        for field_name, raw_value in incoming_record.items():
            write_rescue_object(
                mio,
                source_name=source_name,
                class_name=str(existing_class.get("name", "unknown")),
                field_name=field_name,
                raw_value=raw_value,
                reason="merge_candidate",
                record=incoming_record,
            )

    print(
        f"MERGE CANDIDATE: {source_name} ~ {existing_class.get('name')} ({overlap_score:.2f})"
    )
