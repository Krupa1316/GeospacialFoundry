from enum import Enum


class ClassStatus(str, Enum):
    ACTIVE = "active"
    QUARANTINE = "quarantine"
    DEPRECATED = "deprecated"
    GHOST = "ghost"


class PropertyType(str, Enum):
    INT = "int"
    FLOAT = "float"
    STRING = "string"
    BOOL = "bool"
    DATETIME = "datetime"
    OBJECT = "object"
    ARRAY = "array"
    NULL = "null"


class ConflictStatus(str, Enum):
    CLEAN = "clean"
    SOFT_CONFLICT = "soft_conflict"
    HARD_CONFLICT = "hard_conflict"
    RESOLVED = "resolved"


class ResolutionStrategy(str, Enum):
    COERCE = "coerce"
    UNION_TYPE = "union_type"
    QUARANTINE = "quarantine"
    PROMOTE = "promote"


class StructureType(str, Enum):
    SCALAR = "scalar"
    NESTED_OBJECT = "nested_object"
    ARRAY = "array"
    MIXED = "mixed"


class ClassifierTier(str, Enum):
    RULE = "rule"
    TINY_MODEL = "tiny_model"
    LLM = "llm"
    HUMAN = "human"


class EdgeCardinality(str, Enum):
    ONE_TO_ONE = "one_to_one"
    ONE_TO_MANY = "one_to_many"
    MANY_TO_ONE = "many_to_one"
    MANY_TO_MANY = "many_to_many"


class EdgeStatus(str, Enum):
    ACTIVE = "active"
    CANDIDATE = "candidate"
    DEPRECATED = "deprecated"


class ConnectorStatus(str, Enum):
    ALIVE = "alive"
    DEGRADED = "degraded"
    DEAD = "dead"
    PAUSED = "paused"


class ChangeEventType(str, Enum):
    CLASS_ADDED = "class_added"
    CLASS_DEPRECATED = "class_deprecated"
    PROP_ADDED = "prop_added"
    TYPE_CONFLICT = "type_conflict"
    PROP_DISAPPEARED = "prop_disappeared"
    STRUCTURAL_CHANGE = "structural_change"
    SOURCE_DIED = "source_died"
    CLASS_MERGED = "class_merged"
    SCHEMA_DRIFT = "schema_drift"


class ChangeSeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class ChangeTriggeredBy(str, Enum):
    AUTO_INFERENCE = "auto_inference"
    HUMAN = "human"
    CONNECTOR_EVENT = "connector_event"
    ROLLBACK = "rollback"


class FingerprintAction(str, Enum):
    WRITE = "write"
    RESCUE = "rescue"
    FLAG = "flag"
    DISCARD = "discard"


class BoundaryDecision(str, Enum):
    EXTEND_EXISTING = "extend_existing"
    CREATE_NEW = "create_new"
    MERGE_CLASSES = "merge_classes"
    QUARANTINE = "quarantine"
