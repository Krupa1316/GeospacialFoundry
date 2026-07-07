"""
foundry/scripts/query_ontology.py
Prints the full ontology from Memgraph to terminal.

Usage:
    cd foundry
    python scripts/query_ontology.py
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MemgraphConnection

DIVIDER = "═" * 39


def get_parent_name(mg: MemgraphConnection, class_id: str) -> str:
    rows = mg.fetch(f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:EXTENDS]->(p:ClassNode)
        RETURN p.name AS parent_name
    """)
    return rows[0]["parent_name"] if rows else None


def get_properties(mg: MemgraphConnection, class_id: str) -> list:
    return mg.fetch(f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
        RETURN
            p.raw_name          AS raw_name,
            p.current_type      AS current_type,
            p.semantic_tag      AS semantic_tag,
            p.confidence        AS confidence,
            p.paired_raw_name   AS paired_raw_name
        ORDER BY p.raw_name
    """)


def get_relationships(mg: MemgraphConnection) -> list:
    """Return all named relationship edges between ClassNodes."""
    # We query for each known rel type
    rel_types = [
        "DEPARTED_FROM", "OPERATED_BY", "FLEW_OVER",
        "DOCKED_AT", "REGISTERED_TO", "OCCURRED_AT", "INVOLVES",
    ]
    results = []
    for rel in rel_types:
        rows = mg.fetch(f"""
            MATCH (a:ClassNode)-[r:{rel}]->(b:ClassNode)
            RETURN
                a.name          AS from_class,
                '{rel}'         AS rel_name,
                b.name          AS to_class,
                r.confidence    AS confidence,
                r.cardinality   AS cardinality
        """)
        results.extend(rows)
    return results


def main():
    mg = MemgraphConnection()

    if not mg.test_connection():
        print("[FOUNDRY] Cannot connect to Memgraph. Run: docker compose up -d memgraph")
        sys.exit(1)

    # ── Header ────────────────────────────────────────────────────────────────
    print()
    print(DIVIDER)
    print("FOUNDRY ONTOLOGY — current state")
    print(DIVIDER)
    print()

    # ── Classes ───────────────────────────────────────────────────────────────
    classes = mg.fetch("""
        MATCH (c:ClassNode)
        RETURN
            c.class_id          AS class_id,
            c.name              AS name,
            c.status            AS status,
            c.version           AS version,
            c.observation_count AS observation_count
        ORDER BY c.name
    """)

    for cls in classes:
        cid    = cls["class_id"]
        name   = cls["name"]
        status = cls["status"]
        ver    = cls["version"]
        obs    = cls["observation_count"]
        parent = get_parent_name(mg, cid)
        props  = get_properties(mg, cid)

        print(f"CLASS: {name}  [status: {status}]  [version: {ver}]  [observations: {obs}]")
        if parent:
            print(f"  parent: {parent}")

        if props:
            print(f"  properties ({len(props)}):")
            for p in props:
                raw   = p["raw_name"]
                ptype = p["current_type"].upper()
                stag  = p["semantic_tag"]
                conf  = p["confidence"]
                paired = p["paired_raw_name"]
                paired_str = f"  paired\u2192{paired}" if paired else ""
                print(
                    f"    {raw:<22} {ptype:<8} {stag:<28} confidence: {conf}{paired_str}"
                )
        else:
            print("  properties (0):")
        print()

    # ── Relationships ─────────────────────────────────────────────────────────
    rels = get_relationships(mg)
    print(f"RELATIONSHIPS ({len(rels)}):")
    for r in rels:
        frm  = r["from_class"]
        rel  = r["rel_name"]
        to   = r["to_class"]
        conf = r["confidence"]
        print(f"  {frm:<14} -[{rel}]->  {to:<14} [confidence: {conf}]")

    print()


if __name__ == "__main__":
    main()
