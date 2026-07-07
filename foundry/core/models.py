"""
foundry/core/models.py
All 9 data structures as Python dataclasses.
Every field from the spec is present — nothing simplified, nothing skipped.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional
from uuid import UUID, uuid4

from core.enums import (
    BoundaryDecision,
    ChangeSeverity,
    ChangeEventType,
    ChangeTriggeredBy,
    ClassifierTier,
    ClassStatus,
    ConflictStatus,
    ConnectorStatus,
    EdgeCardinality,
    EdgeStatus,
    FingerprintAction,
    PropertyType,
    ResolutionStrategy,
    StructureType,
)


# ─────────────────────────────────────────────────────────────────────────────
# 1. TypeRecord
# Sub-structure used inside PropertyDescriptor.type_history.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class TypeRecord:
    observed_type: PropertyType
    first_observed: datetime
    last_observed: datetime
    sample_value: str          # one raw value as string for debugging
    occurrence_count: int = 0

    def to_dict(self) -> dict:
        return {
            "observed_type": self.observed_type.value,
            "first_observed": self.first_observed.isoformat(),
            "last_observed": self.last_observed.isoformat(),
            "sample_value": self.sample_value,
            "occurrence_count": self.occurrence_count,
        }


# ─────────────────────────────────────────────────────────────────────────────
# 2. StructRecord
# Sub-structure used inside PropertyDescriptor.structure_history.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class StructRecord:
    observed_structure: StructureType
    first_observed: datetime
    last_observed: datetime

    def to_dict(self) -> dict:
        return {
            "observed_structure": self.observed_structure.value,
            "first_observed": self.first_observed.isoformat(),
            "last_observed": self.last_observed.isoformat(),
        }


# ─────────────────────────────────────────────────────────────────────────────
# 3. ClassNode
# One node per object type. Stored in Memgraph.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class ClassNode:
    name: str
    # identity
    class_id: UUID = field(default_factory=uuid4)
    canonical_name: str = ""           # normalised slug e.g. "aircraft"
    # hierarchy
    parent_id: Optional[UUID] = None   # None = root class
    # sourcing
    source_connector_ids: List[UUID] = field(default_factory=list)
    # lifecycle
    status: ClassStatus = ClassStatus.ACTIVE
    observation_count: int = 0
    is_auto_generated: bool = True
    # timestamps
    first_seen: datetime = field(default_factory=datetime.utcnow)
    last_seen: datetime = field(default_factory=datetime.utcnow)
    # versioning
    version: int = 1                   # increments on structural changes only

    def to_dict(self) -> dict:
        return {
            "class_id": str(self.class_id),
            "name": self.name,
            "canonical_name": self.canonical_name,
            "parent_id": str(self.parent_id) if self.parent_id else None,
            "source_connector_ids": [str(x) for x in self.source_connector_ids],
            "status": self.status.value,
            "observation_count": self.observation_count,
            "is_auto_generated": self.is_auto_generated,
            "first_seen": self.first_seen.isoformat(),
            "last_seen": self.last_seen.isoformat(),
            "version": self.version,
        }


# ─────────────────────────────────────────────────────────────────────────────
# 4. PropertyDescriptor
# Attached to ClassNode. Stored in Memgraph as a node with HAS_PROPERTY edge.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class PropertyDescriptor:
    raw_name: str                      # original field name from source exactly
    class_id: UUID                     # which ClassNode this belongs to
    # identity
    prop_id: UUID = field(default_factory=uuid4)
    canonical_name: str = ""           # normalised e.g. "velocity"
    semantic_tag: str = "unknown"      # e.g. "spatial.lat", "identifier", "measurement"
    # type tracking — handles failure mode #1 type conflict
    current_type: PropertyType = PropertyType.STRING
    type_history: List[TypeRecord] = field(default_factory=list)
    conflict_status: ConflictStatus = ConflictStatus.CLEAN
    resolution_strategy: Optional[ResolutionStrategy] = None
    # structure tracking — handles failure mode #6 structural change
    structure_type: StructureType = StructureType.SCALAR
    structure_history: List[StructRecord] = field(default_factory=list)
    # safety net
    rescue_bucket: bool = False        # if True, stored raw in MinIO, not inferred
    # quality signals
    null_rate: float = 0.0             # handles failure mode #5 null flooding
    frequency: float = 1.0            # how often this field appears in records
    confidence: float = 1.0           # classifier confidence in semantic_tag
    classifier_tier: ClassifierTier = ClassifierTier.HUMAN
    # spatial pairing
    paired_with_prop_id: Optional[UUID] = None  # lat linked to lon
    # sourcing
    source_connector_id: Optional[UUID] = None
    # timestamps — handles failure mode #2 field disappearance
    first_seen: datetime = field(default_factory=datetime.utcnow)
    last_seen: datetime = field(default_factory=datetime.utcnow)
    disappearance_count: int = 0

    def to_dict(self) -> dict:
        return {
            "prop_id": str(self.prop_id),
            "raw_name": self.raw_name,
            "class_id": str(self.class_id),
            "canonical_name": self.canonical_name,
            "semantic_tag": self.semantic_tag,
            "current_type": self.current_type.value,
            "type_history": [t.to_dict() for t in self.type_history],
            "conflict_status": self.conflict_status.value,
            "resolution_strategy": self.resolution_strategy.value if self.resolution_strategy else None,
            "structure_type": self.structure_type.value,
            "structure_history": [s.to_dict() for s in self.structure_history],
            "rescue_bucket": self.rescue_bucket,
            "null_rate": self.null_rate,
            "frequency": self.frequency,
            "confidence": self.confidence,
            "classifier_tier": self.classifier_tier.value,
            "paired_with_prop_id": str(self.paired_with_prop_id) if self.paired_with_prop_id else None,
            "source_connector_id": str(self.source_connector_id) if self.source_connector_id else None,
            "first_seen": self.first_seen.isoformat(),
            "last_seen": self.last_seen.isoformat(),
            "disappearance_count": self.disappearance_count,
        }


# ─────────────────────────────────────────────────────────────────────────────
# 5. RelationshipEdge
# Neo4j/Memgraph edge between two ClassNodes.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class RelationshipEdge:
    name: str                          # e.g. "departed_from"
    from_class_id: UUID
    to_class_id: UUID
    # identity
    edge_id: UUID = field(default_factory=uuid4)
    cardinality: EdgeCardinality = EdgeCardinality.ONE_TO_MANY
    # safety — handles failure mode #8 circular relationship
    traversal_depth_limit: int = 6
    is_bidirectional: bool = False
    # cascade control — handles failure mode #9 cascade corruption
    propagate_changes: bool = False    # MUST stay False by default
    # trust
    confidence: float = 1.0
    is_auto_detected: bool = False
    observation_count: int = 0
    status: EdgeStatus = EdgeStatus.ACTIVE

    def to_dict(self) -> dict:
        return {
            "edge_id": str(self.edge_id),
            "name": self.name,
            "from_class_id": str(self.from_class_id),
            "to_class_id": str(self.to_class_id),
            "cardinality": self.cardinality.value,
            "traversal_depth_limit": self.traversal_depth_limit,
            "is_bidirectional": self.is_bidirectional,
            "propagate_changes": self.propagate_changes,
            "confidence": self.confidence,
            "is_auto_detected": self.is_auto_detected,
            "observation_count": self.observation_count,
            "status": self.status.value,
        }


# ─────────────────────────────────────────────────────────────────────────────
# 6. ConnectorRecord
# One record per data source. Stored in PostgreSQL.
# Handles failure mode #10 source death.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class ConnectorRecord:
    name: str
    endpoint: str
    # identity
    connector_id: UUID = field(default_factory=uuid4)
    # health — handles failure mode #10 source death
    status: ConnectorStatus = ConnectorStatus.ALIVE
    last_successful_pull: datetime = field(default_factory=datetime.utcnow)
    stale_threshold_mins: int = 30
    # drift detection
    schema_hash: str = ""              # hash of last seen field list
    schema_hash_history: List[dict] = field(default_factory=list)
    # relationships
    classes_fed: List[UUID] = field(default_factory=list)
    # throughput
    records_per_minute: float = 0.0


# ─────────────────────────────────────────────────────────────────────────────
# 7. OntologyChangeEvent
# Append-only. Written on every schema mutation. Stored in PostgreSQL.
# Handles failure mode #11 version explosion — events not snapshots.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class OntologyChangeEvent:
    event_type: ChangeEventType
    entity_id: UUID                    # which ClassNode or PropertyDescriptor changed
    # identity
    event_id: UUID = field(default_factory=uuid4)
    timestamp: datetime = field(default_factory=datetime.utcnow)
    # severity
    severity: ChangeSeverity = ChangeSeverity.INFO
    # diff — before and after state as JSON strings
    before_state: str = "{}"
    after_state: str = "{}"
    # audit
    triggered_by: ChangeTriggeredBy = ChangeTriggeredBy.AUTO_INFERENCE
    rolled_back: bool = False


# ─────────────────────────────────────────────────────────────────────────────
# 8. FingerprintResult
# Ephemeral. Pipeline output per field per incoming record.
# NOT stored in graph — used to decide what to write.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class FingerprintResult:
    raw_field: str
    raw_value_sample: str
    inferred_type: PropertyType
    is_null: bool = False
    semantic_tag: str = "unknown"
    conflicts_with_existing: bool = False
    action: FingerprintAction = FingerprintAction.WRITE
    paired_with: Optional[str] = None
    classifier_tier: ClassifierTier = ClassifierTier.RULE
    confidence: float = 1.0


# ─────────────────────────────────────────────────────────────────────────────
# 9. ClassBoundaryDecision
# Written whenever engine decides extend vs create. Stored in PostgreSQL.
# Handles failure mode #4 class boundary ambiguity.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class ClassBoundaryDecision:
    incoming_field_set: List[str]
    decision: BoundaryDecision
    # identity
    decision_id: UUID = field(default_factory=uuid4)
    timestamp: datetime = field(default_factory=datetime.utcnow)
    # scoring — overlap % against every existing class
    overlap_scores: dict = field(default_factory=dict)  # {str(UUID): float}
    target_class_id: Optional[UUID] = None
    confidence: float = 1.0           # below 0.6 = queue for human review
    human_reviewed: bool = False
    override_reason: Optional[str] = None
