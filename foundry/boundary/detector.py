from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from boundary.embedding_store import embed_class, embed_property, refresh_class_embedding
from boundary.merger import flag_merge_candidate
from boundary.overlap import combined_overlap, normalize_field_name, semantic_overlap, structural_overlap
from core.audit import write_ontology_change_event
from core.connections import MemgraphConnection, MinioConnection, TimescaleConnection
from core.enums import (
    BoundaryDecision,
    ChangeEventType,
    ChangeSeverity,
    ChangeTriggeredBy,
    ClassStatus,
    FingerprintAction,
)
from core.models import ClassBoundaryDecision, ClassNode
from core.rescue import write_rescue_object


THRESHOLDS = {
    "extend_existing": 0.70,
    "create_new": 0.35,
    "merge_candidate": 0.85,
    "quarantine": 0.35,
    "human_review": 0.60,
}


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


def _active_classes(mg: MemgraphConnection) -> list[dict[str, Any]]:
    return mg.fetch(
        """
        MATCH (c:ClassNode)
        WHERE c.status = 'active'
        RETURN c.class_id AS class_id,
               c.name AS name,
               c.canonical_name AS canonical_name,
               c.status AS status,
               c.version AS version,
               c.parent_id AS parent_id,
               c.is_auto_generated AS is_auto_generated
        ORDER BY c.name
        """
    )


def _class_properties(mg: MemgraphConnection, class_id: str) -> list[dict[str, Any]]:
    return mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN p.prop_id AS prop_id,
               p.class_id AS class_id,
               p.raw_name AS raw_name,
               p.canonical_name AS canonical_name,
               p.semantic_tag AS semantic_tag,
               p.current_type AS current_type,
               p.confidence AS confidence
        """
    )


def _insert_boundary_decision(
    ts: TimescaleConnection,
    incoming_field_set: list[str],
    overlap_scores: dict[str, float],
    decision: BoundaryDecision,
    confidence: float,
    target_class_id: str | None,
    source_name: str,
    human_reviewed: bool,
) -> str:
    decision_id = str(uuid4())
    ts.execute(
        """
        INSERT INTO class_boundary_decisions
            (decision_id, timestamp, incoming_field_set, overlap_scores,
             decision, target_class_id, confidence, human_reviewed, override_reason)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            decision_id,
            datetime.utcnow(),
            json.dumps(incoming_field_set),
            json.dumps(overlap_scores),
            decision.value,
            target_class_id,
            confidence,
            human_reviewed,
            f"source={source_name}",
        ),
    )
    return decision_id


def extend_class(class_id: UUID | str, new_fingerprints: list) -> None:
    mg = MemgraphConnection()
    ts = TimescaleConnection()

    class_rows = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        RETURN c.class_id AS class_id, c.name AS name, c.version AS version
        LIMIT 1
        """
    )
    if not class_rows:
        return
    class_row = class_rows[0]
    class_name = class_row["name"]

    existing_props = _class_properties(mg, str(class_id))
    existing_names = {normalize_field_name(p.get("canonical_name") or p.get("raw_name") or "") for p in existing_props}
    added = 0

    for fp in new_fingerprints:
        if fp.action != FingerprintAction.WRITE:
            continue
        canonical_name = normalize_field_name(fp.raw_field)
        if canonical_name in existing_names:
            continue

        prop_id = str(uuid4())
        now = datetime.utcnow().isoformat()
        raw_escaped = _escape(fp.raw_field)
        canonical_escaped = _escape(canonical_name)
        semantic_escaped = _escape(fp.semantic_tag)

        mg.execute(
            f"""
            CREATE (p:PropertyDescriptor {{
                prop_id: '{prop_id}',
                raw_name: '{raw_escaped}',
                class_id: '{class_id}',
                canonical_name: '{canonical_escaped}',
                semantic_tag: '{semantic_escaped}',
                current_type: '{fp.inferred_type.value}',
                conflict_status: 'clean',
                resolution_strategy: null,
                structure_type: 'scalar',
                rescue_bucket: false,
                null_rate: {1.0 if fp.is_null else 0.0},
                frequency: 1.0,
                confidence: {float(fp.confidence)},
                classifier_tier: '{fp.classifier_tier.value}',
                paired_raw_name: null,
                paired_with_prop_id: null,
                source_connector_id: null,
                first_seen: '{now}',
                last_seen: '{now}',
                disappearance_count: 0
            }})
            """
        )
        mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_id}'}})
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            MERGE (c)-[:HAS_PROPERTY]->(p)
            """
        )

        prop_row = {
            "prop_id": prop_id,
            "class_id": str(class_id),
            "raw_name": fp.raw_field,
            "semantic_tag": fp.semantic_tag,
            "canonical_name": canonical_name,
            "confidence": float(fp.confidence),
        }
        embed_property(prop_row, class_name)
        write_ontology_change_event(
            ts,
            event_type=ChangeEventType.PROP_ADDED,
            entity_id=prop_id,
            before_state={},
            after_state={"class": class_name, "field": fp.raw_field, "semantic_tag": fp.semantic_tag},
            severity=ChangeSeverity.INFO,
            triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
        )
        existing_names.add(canonical_name)
        added += 1

    if added > 0:
        mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_id}'}})
            SET c.version = coalesce(c.version, 1) + 1
            """
        )
        refresh_class_embedding(UUID(str(class_id)))
        write_ontology_change_event(
            ts,
            event_type=ChangeEventType.CLASS_ADDED,
            entity_id=str(class_id),
            before_state={"action": "extend", "added": 0},
            after_state={"action": "extend", "added": added},
            severity=ChangeSeverity.INFO,
            triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
        )


def create_class(
    fingerprints: list,
    source_name: str,
    parent_id: UUID | None = None,
) -> ClassNode:
    mg = MemgraphConnection()
    ts = TimescaleConnection()

    inferred_name = re.sub(r"[^A-Za-z]", "", source_name.title()) or "AutoClass"
    if inferred_name.endswith("s"):
        inferred_name = inferred_name[:-1]
    class_node = ClassNode(
        name=inferred_name,
        canonical_name=normalize_field_name(inferred_name),
        parent_id=parent_id,
        status=ClassStatus.ACTIVE,
        observation_count=1,
        is_auto_generated=True,
    )

    pid = f"'{class_node.parent_id}'" if class_node.parent_id else "null"
    mg.execute(
        f"""
        MERGE (c:ClassNode {{class_id: '{class_node.class_id}'}})
        SET c.name = '{_escape(class_node.name)}',
            c.canonical_name = '{_escape(class_node.canonical_name)}',
            c.parent_id = {pid},
            c.status = 'active',
            c.observation_count = 1,
            c.is_auto_generated = true,
            c.first_seen = '{datetime.utcnow().isoformat()}',
            c.last_seen = '{datetime.utcnow().isoformat()}',
            c.version = 1,
            c.source_connector_ids = []
        """
    )

    props_for_embedding = []
    for fp in fingerprints:
        if fp.action != FingerprintAction.WRITE:
            continue
        prop_id = str(uuid4())
        canonical = normalize_field_name(fp.raw_field)
        mg.execute(
            f"""
            CREATE (p:PropertyDescriptor {{
                prop_id: '{prop_id}',
                raw_name: '{_escape(fp.raw_field)}',
                class_id: '{class_node.class_id}',
                canonical_name: '{_escape(canonical)}',
                semantic_tag: '{_escape(fp.semantic_tag)}',
                current_type: '{fp.inferred_type.value}',
                conflict_status: 'clean',
                resolution_strategy: null,
                structure_type: 'scalar',
                rescue_bucket: false,
                null_rate: {1.0 if fp.is_null else 0.0},
                frequency: 1.0,
                confidence: {float(fp.confidence)},
                classifier_tier: '{fp.classifier_tier.value}',
                paired_raw_name: null,
                paired_with_prop_id: null,
                source_connector_id: null,
                first_seen: '{datetime.utcnow().isoformat()}',
                last_seen: '{datetime.utcnow().isoformat()}',
                disappearance_count: 0
            }})
            """
        )
        mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_node.class_id}'}})
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            MERGE (c)-[:HAS_PROPERTY]->(p)
            """
        )
        props_for_embedding.append(
            {
                "prop_id": prop_id,
                "class_id": str(class_node.class_id),
                "raw_name": fp.raw_field,
                "semantic_tag": fp.semantic_tag,
                "canonical_name": canonical,
                "confidence": float(fp.confidence),
            }
        )

    write_ontology_change_event(
        ts,
        event_type=ChangeEventType.CLASS_ADDED,
        entity_id=str(class_node.class_id),
        before_state={},
        after_state={"class": class_node.name, "source": source_name},
        severity=ChangeSeverity.INFO,
        triggered_by=ChangeTriggeredBy.AUTO_INFERENCE,
    )
    embed_class(
        {
            "class_id": str(class_node.class_id),
            "name": class_node.name,
            "canonical_name": class_node.canonical_name,
            "status": "active",
        },
        props_for_embedding,
    )
    return class_node


def make_boundary_decision(
    fingerprints: list,
    connector_id: UUID,
    source_name: str,
    incoming_record: dict[str, Any] | None = None,
) -> ClassBoundaryDecision:
    mg = MemgraphConnection()
    ts = TimescaleConnection()
    mio = MinioConnection()
    ts.ensure_schema()
    mio.ensure_bucket()

    classes = [
        c
        for c in _active_classes(mg)
        if c.get("status") not in {"ghost", "deprecated"}
    ]

    scored_fingerprints = [fp for fp in fingerprints if fp.action == FingerprintAction.WRITE]
    if not scored_fingerprints:
        scored_fingerprints = list(fingerprints)

    known_canonical_names = set()
    for class_row in classes:
        props = _class_properties(mg, str(class_row["class_id"]))
        for prop in props:
            known_canonical_names.add(
                normalize_field_name(prop.get("canonical_name") or prop.get("raw_name") or "")
            )

    filtered_for_scoring = [
        fp
        for fp in scored_fingerprints
        if normalize_field_name(fp.raw_field) in known_canonical_names
    ]
    if filtered_for_scoring:
        scored_fingerprints = filtered_for_scoring

    scored_fingerprints = sorted(
        scored_fingerprints,
        key=lambda fp: float(getattr(fp, "confidence", 0.0)),
        reverse=True,
    )[:8]

    incoming_fields = [normalize_field_name(fp.raw_field) for fp in scored_fingerprints]
    overlap_scores: dict[str, float] = {}
    class_by_id: dict[str, dict[str, Any]] = {}

    print(f"\n[BOUNDARY DETECTOR] Scoring against {len(classes)} existing classes:")
    for class_row in classes:
        class_id = str(class_row["class_id"])
        props = _class_properties(mg, class_id)
        structural = structural_overlap(incoming_fields, UUID(class_id), props)
        semantic = semantic_overlap(scored_fingerprints, UUID(class_id))
        combined = combined_overlap(structural, semantic)
        overlap_scores[class_id] = combined
        class_by_id[class_id] = class_row
        print(
            f"  {class_row['name']:<14} structural: {structural:.2f}  semantic: {semantic:.2f}  combined: {combined:.2f}"
        )

    if not overlap_scores:
        best_id = None
        best_score = 0.0
    else:
        best_id = max(overlap_scores, key=lambda key: overlap_scores[key])
        best_score = overlap_scores[best_id]

    target_class_id = None
    human_reviewed = True

    if best_score >= THRESHOLDS["merge_candidate"]:
        decision = BoundaryDecision.MERGE_CLASSES
        confidence = best_score
        target_class_id = best_id
        human_reviewed = False
    elif best_score >= THRESHOLDS["extend_existing"]:
        decision = BoundaryDecision.EXTEND_EXISTING
        confidence = best_score
        target_class_id = best_id
    elif best_score < THRESHOLDS["create_new"]:
        decision = BoundaryDecision.CREATE_NEW
        confidence = 1.0 - best_score
    else:
        decision = BoundaryDecision.QUARANTINE
        confidence = best_score
        human_reviewed = False

    if confidence < THRESHOLDS["human_review"]:
        human_reviewed = False

    decision_id = _insert_boundary_decision(
        ts,
        incoming_field_set=incoming_fields,
        overlap_scores=overlap_scores,
        decision=decision,
        confidence=confidence,
        target_class_id=target_class_id,
        source_name=source_name,
        human_reviewed=human_reviewed,
    )
    print("[BOUNDARY DETECTOR] ClassBoundaryDecision written to PostgreSQL")

    if decision == BoundaryDecision.EXTEND_EXISTING and target_class_id:
        extend_class(target_class_id, fingerprints)
        target_name = class_by_id[target_class_id]["name"]
        print(f"\n[BOUNDARY DETECTOR] Decision: EXTEND_EXISTING -> {target_name} (combined: {best_score:.2f})")
    elif decision == BoundaryDecision.CREATE_NEW:
        parent_rows = mg.fetch(
            """
            MATCH (c:ClassNode {canonical_name: 'moving_object'})
            RETURN c.class_id AS class_id
            LIMIT 1
            """
        )
        parent_id = UUID(parent_rows[0]["class_id"]) if parent_rows else None
        created = create_class(fingerprints, source_name=source_name, parent_id=parent_id)
        target_class_id = str(created.class_id)
        print(f"\n[BOUNDARY DETECTOR] Decision: CREATE_NEW -> {created.name} (combined: {best_score:.2f})")
    elif decision == BoundaryDecision.MERGE_CLASSES and target_class_id:
        flag_merge_candidate(
            existing_class=class_by_id[target_class_id],
            incoming_fingerprints=fingerprints,
            overlap_score=best_score,
            source_name=source_name,
            incoming_record=incoming_record,
        )
        print(f"\n[BOUNDARY DETECTOR] Decision: MERGE_CLASSES -> {class_by_id[target_class_id]['name']} (combined: {best_score:.2f})")
    else:
        if incoming_record:
            for field_name, raw_value in incoming_record.items():
                write_rescue_object(
                    mio,
                    source_name=source_name,
                    class_name="quarantine",
                    field_name=field_name,
                    raw_value=raw_value,
                    reason="boundary_quarantine",
                    record=incoming_record,
                )
        print(f"\n[BOUNDARY DETECTOR] Decision: QUARANTINE (combined: {best_score:.2f})")

    print(
        f"[BOUNDARY DETECTOR] Confidence: {confidence:.2f} — "
        f"{'above' if confidence >= THRESHOLDS['human_review'] else 'below'} human_review threshold"
    )

    return ClassBoundaryDecision(
        incoming_field_set=incoming_fields,
        decision=decision,
        overlap_scores=overlap_scores,
        target_class_id=UUID(target_class_id) if target_class_id else None,
        confidence=confidence,
        human_reviewed=human_reviewed,
        override_reason=f"source={source_name};decision_id={decision_id}",
    )
