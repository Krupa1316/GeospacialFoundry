from __future__ import annotations

from typing import Any

from core.audit import write_ontology_change_event
from core.connections import MemgraphConnection, TimescaleConnection
from core.enums import ChangeEventType, ChangeSeverity, ChangeTriggeredBy


def check_cascade(changed_class_id: str, change_event: dict[str, Any]) -> list[str]:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    ts.ensure_schema()

    parent_rows = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{changed_class_id}'}})
        RETURN c.class_id AS class_id, c.name AS name
        LIMIT 1
        """
    )
    if not parent_rows:
        return []
    parent = parent_rows[0]

    changed_property = str(
        (change_event.get("after_state") or {}).get("field")
        or (change_event.get("after_state") or {}).get("changed_property")
        or ""
    )
    changed_property = changed_property.lower()
    if not changed_property:
        return []

    children = mg.fetch(
        f"""
        MATCH (child:ClassNode)
        WHERE child.parent_id = '{changed_class_id}'
        RETURN child.class_id AS class_id, child.name AS name
        """
    )
    if not children:
        children = mg.fetch(
            f"""
            MATCH (child:ClassNode)-[:EXTENDS]->(parent:ClassNode {{class_id: '{changed_class_id}'}})
            RETURN child.class_id AS class_id, child.name AS name
            """
        )

    event_ids: list[str] = []
    for child in children:
        shared = mg.fetch(
            f"""
            MATCH (c:ClassNode {{class_id: '{child['class_id']}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
            WHERE toLower(coalesce(p.canonical_name, p.raw_name)) = '{changed_property}'
            RETURN p.prop_id AS prop_id
            LIMIT 1
            """
        )
        if not shared:
            continue

        event_id = write_ontology_change_event(
            ts,
            event_type=ChangeEventType.TYPE_CONFLICT,
            entity_id=str(child["class_id"]),
            before_state={"trigger": "parent_schema_change"},
            after_state={
                "parent_class": parent["name"],
                "changed_property": changed_property,
                "child_action": "review_required",
            },
            severity=ChangeSeverity.WARNING,
            triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
        )
        event_ids.append(event_id)

    return event_ids
