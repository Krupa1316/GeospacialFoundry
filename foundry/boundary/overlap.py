from __future__ import annotations

from typing import Iterable
from uuid import UUID

from core.classifier import Stage2Classifier
from core.connections import QdrantConnection


def normalize_field_name(field_name: str) -> str:
    return "".join(ch.lower() if ch.isalnum() else "_" for ch in field_name).strip("_")


def structural_overlap(
    incoming_canonical_names: list[str],
    existing_class_id: UUID,
    existing_properties: list[dict],
) -> float:
    incoming_set = {normalize_field_name(name) for name in incoming_canonical_names if name}
    if not incoming_set:
        return 0.0

    existing_set = {
        normalize_field_name(prop.get("canonical_name") or prop.get("raw_name") or "")
        for prop in existing_properties
    }
    existing_set = {name for name in existing_set if name}
    if not existing_set:
        return 0.0

    intersection = incoming_set.intersection(existing_set)
    denom = max(len(incoming_set), len(existing_set))
    if denom == 0:
        return 0.0
    return len(intersection) / float(denom)


def semantic_overlap(
    incoming_fingerprints: list,
    existing_class_id: UUID,
) -> float:
    try:
        if not incoming_fingerprints:
            return 0.0

        descriptor_parts = []
        for fp in incoming_fingerprints:
            descriptor_parts.append(f"{fp.raw_field}: {fp.semantic_tag}")
        descriptor_text = ". ".join(descriptor_parts)

        classifier = Stage2Classifier()
        classifier._load_tier2()
        incoming_vector = classifier._model.encode([descriptor_text], normalize_embeddings=True)[0]

        from qdrant_client.models import FieldCondition, Filter, MatchValue

        qdrant = QdrantConnection().get_client()
        points, _ = qdrant.scroll(
            collection_name="ontology_embeddings",
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="class_id", match=MatchValue(value=str(existing_class_id))),
                    FieldCondition(key="entity_type", match=MatchValue(value="class")),
                ]
            ),
            with_payload=True,
            with_vectors=True,
            limit=1,
        )
        if not points:
            return 0.0

        class_vector = points[0].vector
        if class_vector is None:
            return 0.0

        class_dim = len(class_vector)
        incoming_list = incoming_vector.tolist()
        if len(incoming_list) > class_dim:
            incoming_list = incoming_list[:class_dim]
        elif len(incoming_list) < class_dim:
            incoming_list = incoming_list + ([0.0] * (class_dim - len(incoming_list)))

        similarity = float(sum(a * b for a, b in zip(incoming_list, class_vector)))
        if similarity < 0.0:
            return 0.0
        if similarity > 1.0:
            return 1.0
        return similarity
    except Exception:
        return 0.0


def combined_overlap(
    structural_score: float,
    semantic_score: float,
    structural_weight: float = 0.6,
    semantic_weight: float = 0.4,
) -> float:
    return (structural_score * structural_weight) + (semantic_score * semantic_weight)
