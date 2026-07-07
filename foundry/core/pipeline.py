from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from core.audit import write_ontology_change_event
from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, MinioConnection, QdrantConnection, TimescaleConnection
from core.enums import (
    ChangeEventType,
    ChangeSeverity,
    ChangeTriggeredBy,
    ConflictStatus,
    FingerprintAction,
    ResolutionStrategy,
)
from core.rescue import write_rescue_object


def _cypher_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


class Stage2Pipeline:
    def __init__(
        self,
        mg: MemgraphConnection | None = None,
        ts: TimescaleConnection | None = None,
        qd: QdrantConnection | None = None,
        mio: MinioConnection | None = None,
        classifier: Stage2Classifier | None = None,
    ):
        self.mg = mg or MemgraphConnection()
        self.ts = ts or TimescaleConnection()
        self.qd = qd or QdrantConnection()
        self.mio = mio or MinioConnection()
        self.classifier = classifier or Stage2Classifier()

    def ensure_bootstrap(self):
        self.ts.ensure_schema()
        self.qd.ensure_collection()
        self.mio.ensure_bucket()

    def _get_class_id(self, class_name: str) -> str | None:
        class_name_escaped = _cypher_escape(class_name)
        rows = self.mg.fetch(
            f"""
            MATCH (c:ClassNode)
            WHERE toLower(c.name) = toLower('{class_name_escaped}')
               OR toLower(c.canonical_name) = toLower('{class_name_escaped}')
            RETURN c.class_id AS class_id
            LIMIT 1
            """
        )
        if not rows:
            return None
        return rows[0]["class_id"]

    def _find_property(self, class_id: str, raw_field: str) -> dict[str, Any] | None:
        field_escaped = _cypher_escape(raw_field)
        rows = self.mg.fetch(
            f"""
            MATCH (p:PropertyDescriptor {{class_id: '{class_id}', raw_name: '{field_escaped}'}})
            RETURN p.prop_id AS prop_id,
                   p.current_type AS current_type,
                   p.semantic_tag AS semantic_tag,
                   p.conflict_status AS conflict_status,
                   p.rescue_bucket AS rescue_bucket,
                   p.confidence AS confidence
            LIMIT 1
            """
        )
        if not rows:
            return None
        return rows[0]

    def _create_property(self, class_id: str, raw_field: str, fingerprint) -> str:
        prop_id = str(uuid4())
        now = datetime.utcnow().isoformat()
        raw_field_escaped = _cypher_escape(raw_field)
        canonical = _cypher_escape(raw_field.lower())
        semantic_tag = _cypher_escape(fingerprint.semantic_tag)

        self.mg.execute(
            f"""
            CREATE (p:PropertyDescriptor {{
                prop_id: '{prop_id}',
                raw_name: '{raw_field_escaped}',
                class_id: '{class_id}',
                canonical_name: '{canonical}',
                semantic_tag: '{semantic_tag}',
                current_type: '{fingerprint.inferred_type.value}',
                conflict_status: 'clean',
                resolution_strategy: null,
                structure_type: 'scalar',
                rescue_bucket: false,
                null_rate: {1.0 if fingerprint.is_null else 0.0},
                frequency: 1.0,
                confidence: {float(fingerprint.confidence)},
                classifier_tier: '{fingerprint.classifier_tier.value}',
                paired_raw_name: null,
                paired_with_prop_id: null,
                source_connector_id: null,
                first_seen: '{now}',
                last_seen: '{now}',
                disappearance_count: 0
            }})
            """
        )
        self.mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_id}'}})
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            MERGE (c)-[:HAS_PROPERTY]->(p)
            """
        )
        return prop_id

    def _mark_conflict(self, prop_id: str):
        now = datetime.utcnow().isoformat()
        self.mg.execute(
            f"""
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            SET p.conflict_status = '{ConflictStatus.HARD_CONFLICT.value}',
                p.resolution_strategy = '{ResolutionStrategy.QUARANTINE.value}',
                p.last_seen = '{now}'
            """
        )

    def _mark_rescue(self, prop_id: str):
        now = datetime.utcnow().isoformat()
        self.mg.execute(
            f"""
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            SET p.rescue_bucket = true,
                p.last_seen = '{now}'
            """
        )

    def _update_property_observation(self, prop_id: str, fingerprint):
        now = datetime.utcnow().isoformat()
        semantic_tag = _cypher_escape(fingerprint.semantic_tag)
        self.mg.execute(
            f"""
            MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
            SET p.semantic_tag = '{semantic_tag}',
                p.confidence = {float(fingerprint.confidence)},
                p.classifier_tier = '{fingerprint.classifier_tier.value}',
                p.last_seen = '{now}',
                p.null_rate = CASE WHEN {str(fingerprint.is_null).lower()} THEN 1.0 ELSE 0.0 END
            """
        )

    def _upsert_embedding(self, entity_id: str, entity_name: str, class_id: str, confidence: float):
        try:
            self.classifier._load_tier2()
            vector = self.classifier._model.encode([entity_name], normalize_embeddings=True)[0]

            from qdrant_client.models import PointStruct

            collection_info = self.qd.get_client().get_collection("ontology_embeddings")
            target_dim = int(collection_info.config.params.vectors.size)
            vector_list = vector.tolist()
            if len(vector_list) > target_dim:
                vector_list = vector_list[:target_dim]
            elif len(vector_list) < target_dim:
                vector_list = vector_list + ([0.0] * (target_dim - len(vector_list)))

            point = PointStruct(
                id=entity_id,
                vector=vector_list,
                payload={
                    "class_id": class_id,
                    "entity_type": "property",
                    "status": "active",
                    "confidence": float(confidence),
                },
            )
            self.qd.get_client().upsert(collection_name="ontology_embeddings", points=[point])
        except Exception:
            return

    def process_record(
        self,
        record: dict[str, Any],
        class_name: str = "Aircraft",
        source_name: str = "simulated",
    ) -> dict[str, Any]:
        self.ensure_bootstrap()
        class_id = self._get_class_id(class_name)
        if class_id is None:
            raise RuntimeError(f"Class '{class_name}' not found. Seed ontology before Stage 2 gates.")

        summary = {
            "class_id": class_id,
            "processed_fields": 0,
            "written_properties": 0,
            "conflicts": 0,
            "rescued": 0,
            "rescue_objects": [],
            "events": [],
        }

        self.mg.execute(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_id}'}})
            SET c.observation_count = coalesce(c.observation_count, 0) + 1,
                c.last_seen = '{datetime.utcnow().isoformat()}'
            """
        )

        for raw_field, raw_value in record.items():
            summary["processed_fields"] += 1
            fingerprint = self.classifier.classify_field(raw_field, raw_value)
            existing = self._find_property(class_id, raw_field)

            if existing is None:
                if fingerprint.action == FingerprintAction.RESCUE:
                    object_name = write_rescue_object(
                        self.mio,
                        source_name=source_name,
                        class_name=class_name,
                        field_name=raw_field,
                        raw_value=raw_value,
                        reason="low_confidence_or_unknown_field",
                        record=record,
                    )
                    event_id = write_ontology_change_event(
                        self.ts,
                        event_type=ChangeEventType.SCHEMA_DRIFT,
                        entity_id=UUID(class_id),
                        before_state={"class": class_name},
                        after_state={
                            "field": raw_field,
                            "action": FingerprintAction.RESCUE.value,
                            "rescue_object": object_name,
                        },
                        severity=ChangeSeverity.WARNING,
                        triggered_by=ChangeTriggeredBy.CONNECTOR_EVENT,
                    )
                    summary["rescued"] += 1
                    summary["rescue_objects"].append(object_name)
                    summary["events"].append(event_id)
                    continue

                prop_id = self._create_property(class_id, raw_field, fingerprint)
                self._upsert_embedding(prop_id, raw_field, class_id, float(fingerprint.confidence))
                event_id = write_ontology_change_event(
                    self.ts,
                    event_type=ChangeEventType.PROP_ADDED,
                    entity_id=UUID(prop_id),
                    before_state={},
                    after_state={
                        "class": class_name,
                        "field": raw_field,
                        "inferred_type": fingerprint.inferred_type.value,
                        "semantic_tag": fingerprint.semantic_tag,
                        "confidence": float(fingerprint.confidence),
                    },
                    severity=ChangeSeverity.INFO,
                    triggered_by=ChangeTriggeredBy.CONNECTOR_EVENT,
                )
                summary["written_properties"] += 1
                summary["events"].append(event_id)
                continue

            existing_type = existing["current_type"]
            inferred_type = fingerprint.inferred_type.value
            if existing_type != inferred_type and inferred_type != "null":
                self._mark_conflict(existing["prop_id"])
                object_name = write_rescue_object(
                    self.mio,
                    source_name=source_name,
                    class_name=class_name,
                    field_name=raw_field,
                    raw_value=raw_value,
                    reason=f"type_conflict_existing_{existing_type}_incoming_{inferred_type}",
                    record=record,
                )
                event_id = write_ontology_change_event(
                    self.ts,
                    event_type=ChangeEventType.TYPE_CONFLICT,
                    entity_id=UUID(existing["prop_id"]),
                    before_state={
                        "field": raw_field,
                        "existing_type": existing_type,
                        "existing_conflict_status": existing["conflict_status"],
                    },
                    after_state={
                        "field": raw_field,
                        "incoming_type": inferred_type,
                        "conflict_status": ConflictStatus.HARD_CONFLICT.value,
                        "resolution_strategy": ResolutionStrategy.QUARANTINE.value,
                        "rescue_object": object_name,
                    },
                    severity=ChangeSeverity.WARNING,
                    triggered_by=ChangeTriggeredBy.CONNECTOR_EVENT,
                )
                summary["conflicts"] += 1
                summary["rescue_objects"].append(object_name)
                summary["events"].append(event_id)
                continue

            self._update_property_observation(existing["prop_id"], fingerprint)
            self._upsert_embedding(existing["prop_id"], raw_field, class_id, float(fingerprint.confidence))

            if fingerprint.action == FingerprintAction.RESCUE:
                self._mark_rescue(existing["prop_id"])
                object_name = write_rescue_object(
                    self.mio,
                    source_name=source_name,
                    class_name=class_name,
                    field_name=raw_field,
                    raw_value=raw_value,
                    reason="classified_for_rescue",
                    record=record,
                )
                event_id = write_ontology_change_event(
                    self.ts,
                    event_type=ChangeEventType.SCHEMA_DRIFT,
                    entity_id=UUID(existing["prop_id"]),
                    before_state={"field": raw_field, "rescue_bucket": existing["rescue_bucket"]},
                    after_state={"field": raw_field, "rescue_bucket": True, "rescue_object": object_name},
                    severity=ChangeSeverity.WARNING,
                    triggered_by=ChangeTriggeredBy.CONNECTOR_EVENT,
                )
                summary["rescued"] += 1
                summary["rescue_objects"].append(object_name)
                summary["events"].append(event_id)

        return summary
