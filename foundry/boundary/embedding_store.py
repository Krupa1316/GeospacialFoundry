from __future__ import annotations

from typing import Any
from uuid import UUID

from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, QdrantConnection

QDRANT_COLLECTION = "ontology_embeddings"
EMBEDDING_MODEL = "all-MiniLM-L6-v2"


def _target_dim() -> int:
    try:
        info = QdrantConnection().get_client().get_collection(QDRANT_COLLECTION)
        return int(info.config.params.vectors.size)
    except Exception:
        return 768


def _fit_vector(vector: list[float], target_dim: int) -> list[float]:
    if len(vector) == target_dim:
        return vector
    if len(vector) > target_dim:
        return vector[:target_dim]
    return vector + ([0.0] * (target_dim - len(vector)))


def _embed_text(text: str) -> list[float]:
    classifier = Stage2Classifier()
    classifier._load_tier2()
    vector = classifier._model.encode([text], normalize_embeddings=True)[0]
    return _fit_vector(vector.tolist(), _target_dim())


def embed_class(class_node: dict[str, Any], properties: list[dict[str, Any]]) -> None:
    from qdrant_client.models import PointStruct

    class_id = str(class_node["class_id"])
    class_name = class_node.get("name", "unknown")
    semantic_tags = [
        str(prop.get("semantic_tag", "unknown"))
        for prop in properties
        if prop.get("semantic_tag")
    ]
    text = f"{class_name}: {' '.join(semantic_tags)}"
    vector = _embed_text(text)

    payload = {
        "class_id": class_id,
        "entity_type": "class",
        "name": class_name,
        "canonical_name": class_node.get("canonical_name", class_name.lower()),
        "status": class_node.get("status", "active"),
        "property_count": len(properties),
        "confidence": 1.0,
    }

    point = PointStruct(
        id=class_id,
        vector=vector,
        payload=payload,
    )
    QdrantConnection().get_client().upsert(collection_name=QDRANT_COLLECTION, points=[point])


def embed_property(prop: dict[str, Any], class_name: str) -> None:
    from qdrant_client.models import PointStruct

    prop_id = str(prop["prop_id"])
    class_id = str(prop["class_id"])
    raw_name = str(prop.get("raw_name", ""))
    semantic_tag = str(prop.get("semantic_tag", "unknown"))
    canonical_name = str(prop.get("canonical_name", raw_name.lower()))
    confidence = float(prop.get("confidence", 1.0))

    text = f"{class_name} {raw_name} {semantic_tag} {canonical_name}"
    vector = _embed_text(text)

    payload = {
        "prop_id": prop_id,
        "class_id": class_id,
        "entity_type": "property",
        "raw_name": raw_name,
        "semantic_tag": semantic_tag,
        "confidence": confidence,
    }
    point = PointStruct(id=prop_id, vector=vector, payload=payload)
    QdrantConnection().get_client().upsert(collection_name=QDRANT_COLLECTION, points=[point])


def get_all_class_embeddings() -> list[dict[str, Any]]:
    from qdrant_client.models import FieldCondition, Filter, MatchValue

    client = QdrantConnection().get_client()
    points, _ = client.scroll(
        collection_name=QDRANT_COLLECTION,
        scroll_filter=Filter(
            must=[
                FieldCondition(key="entity_type", match=MatchValue(value="class")),
                FieldCondition(key="status", match=MatchValue(value="active")),
            ]
        ),
        with_payload=True,
        with_vectors=True,
        limit=1000,
    )

    result = []
    for point in points:
        payload = point.payload or {}
        result.append(
            {
                "class_id": payload.get("class_id"),
                "name": payload.get("name"),
                "vector": point.vector,
            }
        )
    return result


def refresh_class_embedding(class_id: UUID) -> None:
    mg = MemgraphConnection()
    rows = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        RETURN c.class_id AS class_id,
               c.name AS name,
               c.canonical_name AS canonical_name,
               c.status AS status
        LIMIT 1
        """
    )
    if not rows:
        return
    class_row = rows[0]

    props = mg.fetch(
        f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN p.prop_id AS prop_id,
               p.class_id AS class_id,
               p.raw_name AS raw_name,
               p.semantic_tag AS semantic_tag,
               p.canonical_name AS canonical_name,
               p.confidence AS confidence
        """
    )
    embed_class(class_row, props)


def remove_class_embedding(class_id: UUID | str) -> None:
    QdrantConnection().get_client().delete(
        collection_name=QDRANT_COLLECTION,
        points_selector=[str(class_id)],
    )


def rebuild_active_class_embeddings() -> None:
    mg = MemgraphConnection()
    classes = mg.fetch(
        """
        MATCH (c:ClassNode)
        WHERE c.status = 'active'
        RETURN c.class_id AS class_id,
               c.name AS name,
               c.canonical_name AS canonical_name,
               c.status AS status
        """
    )
    for class_row in classes:
        props = mg.fetch(
            f"""
            MATCH (c:ClassNode {{class_id: '{class_row['class_id']}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
            RETURN p.prop_id AS prop_id,
                   p.class_id AS class_id,
                   p.raw_name AS raw_name,
                   p.semantic_tag AS semantic_tag,
                   p.canonical_name AS canonical_name,
                   p.confidence AS confidence
            """
        )
        embed_class(class_row, props)
