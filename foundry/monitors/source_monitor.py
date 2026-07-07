from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import UUID, uuid4

from core.audit import write_ontology_change_event
from core.connections import MemgraphConnection, TimescaleConnection
from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_timestamptz(value) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    text = str(value).replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def ensure_connector_record(name: str, endpoint: str, classes_fed: list[str], stale_threshold_mins: int = 30) -> str:
    ts = TimescaleConnection()
    ts.ensure_schema()
    existing = ts.fetch(
        "SELECT connector_id FROM connector_records WHERE name = %s LIMIT 1",
        (name,),
    )
    if existing:
        connector_id = str(existing[0]["connector_id"])
        ts.execute(
            """
            UPDATE connector_records
            SET endpoint = %s,
                classes_fed = %s,
                stale_threshold_mins = %s
            WHERE connector_id = %s
            """,
            (endpoint, json.dumps(classes_fed), stale_threshold_mins, connector_id),
        )
        return connector_id

    connector_id = str(uuid4())
    ts.execute(
        """
        INSERT INTO connector_records
            (connector_id, name, endpoint, status, last_successful_pull,
             stale_threshold_mins, schema_hash, schema_hash_history, classes_fed, records_per_minute)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            connector_id,
            name,
            endpoint,
            "alive",
            _utc_now(),
            stale_threshold_mins,
            "",
            json.dumps([]),
            json.dumps(classes_fed),
            0.0,
        ),
    )
    return connector_id


def check_all_connectors() -> list[dict]:
    ts = TimescaleConnection()
    mg = MemgraphConnection()
    ts.ensure_schema()

    connectors = ts.fetch(
        """
        SELECT connector_id, name, endpoint, status, last_successful_pull,
               stale_threshold_mins, classes_fed
        FROM connector_records
        ORDER BY name
        """
    )
    dead_connectors: list[dict] = []

    for conn in connectors:
        last_pull = _parse_timestamptz(conn["last_successful_pull"])
        gap_minutes = (_utc_now() - last_pull).total_seconds() / 60.0
        stale_threshold = int(conn.get("stale_threshold_mins") or 30)
        status = str(conn.get("status") or "alive")

        if gap_minutes > stale_threshold and status != "dead":
            ts.execute(
                "UPDATE connector_records SET status = %s WHERE connector_id = %s",
                ("dead", str(conn["connector_id"])),
            )

            classes_fed = conn.get("classes_fed") or []
            if isinstance(classes_fed, str):
                classes_fed = json.loads(classes_fed)

            affected_classes = []
            for class_name in classes_fed:
                rows = mg.fetch(
                    f"""
                    MATCH (c:ClassNode)
                    WHERE toLower(c.name) = toLower('{str(class_name).replace("'", "\\'")}')
                    RETURN c.class_id AS class_id, c.name AS name
                    LIMIT 1
                    """
                )
                if rows:
                    affected_classes.append(rows[0]["name"])
                    mg.execute(
                        f"""
                        MATCH (c:ClassNode {{class_id: '{rows[0]['class_id']}'}})
                        SET c.last_seen = '{datetime.utcnow().isoformat()}'
                        """
                    )

            write_ontology_change_event(
                ts,
                event_type=ChangeEventType.SOURCE_DIED,
                entity_id=str(conn["connector_id"]),
                before_state={"status": status},
                after_state={
                    "connector": conn["name"],
                    "gap_minutes": round(gap_minutes, 2),
                    "affected_classes": affected_classes,
                },
                severity=ChangeSeverity.CRITICAL,
                triggered_by=ChangeTriggeredBy.CONNECTOR_EVENT,
            )
            dead_connectors.append(dict(conn))

        if gap_minutes <= stale_threshold and status == "dead":
            ts.execute(
                "UPDATE connector_records SET status = %s WHERE connector_id = %s",
                ("alive", str(conn["connector_id"])),
            )
            write_ontology_change_event(
                ts,
                event_type=ChangeEventType.CLASS_ADDED,
                entity_id=str(conn["connector_id"]),
                before_state={"status": "dead"},
                after_state={"status": "alive", "reason": "connector_recovered", "connector": conn["name"]},
                severity=ChangeSeverity.INFO,
                triggered_by=ChangeTriggeredBy.CONNECTOR_EVENT,
            )

    return dead_connectors


def update_connector_pull(connector_id: UUID) -> None:
    ts = TimescaleConnection()
    ts.ensure_schema()
    ts.execute(
        """
        UPDATE connector_records
        SET last_successful_pull = %s,
            status = %s
        WHERE connector_id = %s
        """,
        (_utc_now(), "alive", str(connector_id)),
    )
