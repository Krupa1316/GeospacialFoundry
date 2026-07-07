from __future__ import annotations

import os
from datetime import datetime
from typing import Any

from core.enums import ClassifierTier, FingerprintAction, PropertyType
from core.models import FingerprintResult


def infer_property_type(value: Any) -> PropertyType:
    if value is None:
        return PropertyType.NULL
    if isinstance(value, bool):
        return PropertyType.BOOL
    if isinstance(value, int) and not isinstance(value, bool):
        return PropertyType.INT
    if isinstance(value, float):
        return PropertyType.FLOAT
    if isinstance(value, dict):
        return PropertyType.OBJECT
    if isinstance(value, list):
        return PropertyType.ARRAY
    if isinstance(value, str):
        try:
            datetime.fromisoformat(value.replace("Z", "+00:00"))
            return PropertyType.DATETIME
        except ValueError:
            return PropertyType.STRING
    return PropertyType.STRING


class Stage2Classifier:
    def __init__(self):
        self.enable_tier2 = os.getenv("STAGE2_ENABLE_TIER2", "true").lower() == "true"
        self.tier2_threshold = float(os.getenv("STAGE2_TIER2_THRESHOLD", "0.78"))
        self.rescue_threshold = float(os.getenv("STAGE2_RESCUE_THRESHOLD", "0.70"))
        self.model_name = os.getenv("STAGE2_SENTENCE_MODEL", "all-MiniLM-L6-v2")
        self._model = None
        self._prototype_labels = [
            "identifier",
            "label",
            "spatial.lat",
            "spatial.lon",
            "measurement.altitude",
            "measurement.velocity",
            "state.boolean",
            "attribute.country",
            "temporal.datetime",
            "attribute.category",
        ]
        self._prototype_vectors = None

    def _load_tier2(self):
        if self._model is not None:
            return
        from sentence_transformers import SentenceTransformer

        self._model = SentenceTransformer(self.model_name, device="cpu")
        self._prototype_vectors = self._model.encode(self._prototype_labels, normalize_embeddings=True)

    @staticmethod
    def _rule_classify(field_name: str) -> tuple[str, float] | None:
        field = field_name.lower()

        if "squawk" in field:
            return None
        if field in {"icao24", "mmsi", "id", "identifier", "event_id_src", "org_id"}:
            return "identifier", 0.99
        if "callsign" in field or field == "name":
            return "label", 0.95
        if field in {"latitude", "lat"}:
            return "spatial.lat", 0.99
        if field in {"longitude", "lon", "lng"}:
            return "spatial.lon", 0.99
        if field in {"altitude", "baro_altitude", "geo_altitude"}:
            return "measurement.altitude", 0.95
        if field in {"velocity", "speed"}:
            return "measurement.velocity", 0.95
        if field in {"course", "heading"}:
            return "measurement.heading", 0.93
        if field in {"draught", "draft"}:
            return "measurement.depth", 0.93
        if field in {"on_ground", "is_active", "active"}:
            return "state.boolean", 0.92
        if field in {"origin_country", "country", "flag"}:
            return "attribute.country", 0.92
        if field in {"destination", "ship_name"}:
            return "label", 0.92
        if field in {"timestamp", "time", "datetime"}:
            return "temporal.datetime", 0.92
        if field in {"status", "event_type", "location_type", "org_type", "ship_type"}:
            return "attribute.category", 0.90
        if field in {"eta"}:
            return "temporal.datetime", 0.90
        return None

    def _tier2_classify(self, field_name: str) -> tuple[str, float] | None:
        if not self.enable_tier2:
            return None
        self._load_tier2()
        vector = self._model.encode([field_name], normalize_embeddings=True)[0]

        best_label = "unknown"
        best_score = -1.0
        for index, prototype in enumerate(self._prototype_vectors):
            score = float((vector * prototype).sum())
            if score > best_score:
                best_score = score
                best_label = self._prototype_labels[index]

        if best_score < self.tier2_threshold:
            return None
        return best_label, best_score

    def classify_field(self, raw_field: str, raw_value: Any) -> FingerprintResult:
        inferred_type = infer_property_type(raw_value)
        is_null = raw_value is None

        rule_match = self._rule_classify(raw_field)
        if rule_match is not None:
            semantic_tag, confidence = rule_match
            action = (
                FingerprintAction.RESCUE
                if confidence < self.rescue_threshold
                else FingerprintAction.WRITE
            )
            return FingerprintResult(
                raw_field=raw_field,
                raw_value_sample=str(raw_value),
                inferred_type=inferred_type,
                is_null=is_null,
                semantic_tag=semantic_tag,
                action=action,
                classifier_tier=ClassifierTier.RULE,
                confidence=float(confidence),
            )

        tier2_match = self._tier2_classify(raw_field)
        if tier2_match is not None:
            semantic_tag, confidence = tier2_match
            action = (
                FingerprintAction.RESCUE
                if confidence < self.rescue_threshold
                else FingerprintAction.WRITE
            )
            return FingerprintResult(
                raw_field=raw_field,
                raw_value_sample=str(raw_value),
                inferred_type=inferred_type,
                is_null=is_null,
                semantic_tag=semantic_tag,
                action=action,
                classifier_tier=ClassifierTier.TINY_MODEL,
                confidence=float(confidence),
            )

        return FingerprintResult(
            raw_field=raw_field,
            raw_value_sample=str(raw_value),
            inferred_type=inferred_type,
            is_null=is_null,
            semantic_tag="unknown",
            action=FingerprintAction.RESCUE,
            classifier_tier=ClassifierTier.TINY_MODEL if self.enable_tier2 else ClassifierTier.RULE,
            confidence=0.45,
        )
