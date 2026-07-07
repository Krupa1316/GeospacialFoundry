"""
foundry/api/routers/ontology.py
API endpoints for interrogating the underlying ontology graph (Memgraph).
"""
from fastapi import APIRouter, HTTPException
from typing import Any
from core.connections import MemgraphConnection

router = APIRouter()

@router.get("/classes")
def list_classes() -> list[dict[str, Any]]:
    """Returns all active classes in the ontology."""
    mg = MemgraphConnection()
    return mg.fetch("""
        MATCH (c:ClassNode)
        WHERE c.status = 'active'
        RETURN c.class_id AS id, c.name AS name, c.status AS status, c.parent_id AS parent_id
        ORDER BY c.name
    """)

@router.get("/classes/{class_name}")
def get_class_details(class_name: str) -> dict[str, Any]:
    """Returns details and properties for a specific class."""
    mg = MemgraphConnection()
    
    # 1. Fetch class node
    node = mg.fetch(f"""
        MATCH (c:ClassNode)
        WHERE toLower(c.name) = toLower('{class_name}')
        RETURN c.class_id AS id, c.name AS name, c.status AS status, c.version AS version
        LIMIT 1
    """)
    if not node:
        raise HTTPException(status_code=404, detail=f"Class {class_name} not found")
        
    class_id = node[0]["id"]
    
    # 2. Fetch properties
    props = mg.fetch(f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN p.prop_id AS id, p.canonical_name AS match_field, p.raw_name AS raw_field,
               p.semantic_tag AS semantic_tag, p.current_type AS type,
               p.confidence AS confidence, p.conflict_status AS conflict_status
    """)
    
    return {
        "class": node[0],
        "property_count": len(props),
        "properties": props
    }

@router.get("/changes")
def get_change_events(limit: int = 50):
    """Returns recent semantic changes tracking schema updates (TimescaleDB audit log)."""
    from core.connections import TimescaleConnection
    ts = TimescaleConnection()
    return ts.fetch("SELECT * FROM ontology_change_events ORDER BY timestamp DESC LIMIT %s", (limit,))
