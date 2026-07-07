"""
foundry/scripts/seed_ontology.py
Populates the base ontology into Memgraph.
Writes an OntologyChangeEvent to PostgreSQL on completion.

Usage:
    cd foundry
    python scripts/seed_ontology.py
"""

import json
import os
import sys
from datetime import datetime
from uuid import UUID, uuid4

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MemgraphConnection, TimescaleConnection, MinioConnection, QdrantConnection, RedisConnection
from core.enums import (
    ClassStatus, ClassifierTier, EdgeCardinality, EdgeStatus,
    PropertyType, StructureType, ConflictStatus,
    ChangeEventType, ChangeSeverity, ChangeTriggeredBy,
)


# ─────────────────────────────────────────────────────────────────────────────
# Fixed UUIDs for the seed classes so relationships can reference them
# ─────────────────────────────────────────────────────────────────────────────

ID_MOVING_OBJECT  = UUID("00000000-0000-0000-0000-000000000001")
ID_AIRCRAFT       = UUID("00000000-0000-0000-0000-000000000002")
ID_VESSEL         = UUID("00000000-0000-0000-0000-000000000003")
ID_LOCATION       = UUID("00000000-0000-0000-0000-000000000004")
ID_EVENT          = UUID("00000000-0000-0000-0000-000000000005")
ID_ORGANIZATION   = UUID("00000000-0000-0000-0000-000000000006")

NOW_ISO = datetime.utcnow().isoformat()


def cypher_str(v) -> str:
    """Escape a string value for inline Cypher."""
    if v is None:
        return "null"
    return "'" + str(v).replace("'", "\\'") + "'"


def seed_class(mg: MemgraphConnection, class_id: UUID, name: str,
               canonical_name: str, parent_id=None, is_auto_generated: bool = True):
    pid = f"'{str(parent_id)}'" if parent_id else "null"
    mg.execute(f"""
        MERGE (c:ClassNode {{class_id: '{class_id}'}})
        SET c.name = '{name}',
            c.canonical_name = '{canonical_name}',
            c.parent_id = {pid},
            c.status = 'active',
            c.observation_count = 0,
            c.is_auto_generated = {str(is_auto_generated).lower()},
            c.first_seen = '{NOW_ISO}',
            c.last_seen = '{NOW_ISO}',
            c.version = 1,
            c.source_connector_ids = []
    """)
    return class_id


def seed_property(mg: MemgraphConnection, class_id: UUID, raw_name: str,
                  canonical_name: str, semantic_tag: str, prop_type: PropertyType,
                  confidence: float = 1.0,
                  classifier_tier: ClassifierTier = ClassifierTier.HUMAN,
                  paired_raw: str = None) -> UUID:
    prop_id = uuid4()
    mg.execute(f"""
        CREATE (p:PropertyDescriptor {{
            prop_id: '{prop_id}',
            raw_name: '{raw_name}',
            class_id: '{class_id}',
            canonical_name: '{canonical_name}',
            semantic_tag: '{semantic_tag}',
            current_type: '{prop_type.value}',
            conflict_status: 'clean',
            resolution_strategy: null,
            structure_type: 'scalar',
            rescue_bucket: false,
            null_rate: 0.0,
            frequency: 1.0,
            confidence: {confidence},
            classifier_tier: '{classifier_tier.value}',
            paired_raw_name: {cypher_str(paired_raw)},
            paired_with_prop_id: null,
            source_connector_id: null,
            first_seen: '{NOW_ISO}',
            last_seen: '{NOW_ISO}',
            disappearance_count: 0
        }})
    """)
    # HAS_PROPERTY edge
    mg.execute(f"""
        MATCH (c:ClassNode {{class_id: '{class_id}'}})
        MATCH (p:PropertyDescriptor {{prop_id: '{prop_id}'}})
        MERGE (c)-[:HAS_PROPERTY]->(p)
    """)
    return prop_id


def wire_paired_props(mg: MemgraphConnection, class_id: UUID):
    """Link lat↔lon paired_with_prop_id after all properties are created."""
    props = mg.fetch(f"""
        MATCH (p:PropertyDescriptor {{class_id: '{class_id}'}})
        WHERE p.paired_raw_name IS NOT NULL
        RETURN p.prop_id AS prop_id, p.paired_raw_name AS paired_raw_name
    """)
    for row in props:
        partner = mg.fetch(f"""
            MATCH (q:PropertyDescriptor {{class_id: '{class_id}', raw_name: '{row['paired_raw_name']}'}})
            RETURN q.prop_id AS prop_id
        """)
        if partner:
            mg.execute(f"""
                MATCH (p:PropertyDescriptor {{prop_id: '{row['prop_id']}'}})
                SET p.paired_with_prop_id = '{partner[0]['prop_id']}'
            """)


def seed_edge(mg: MemgraphConnection, from_id: UUID, to_id: UUID,
              rel_name: str, cardinality: EdgeCardinality):
    edge_id = uuid4()
    mg.execute(f"""
        MATCH (a:ClassNode {{class_id: '{from_id}'}})
        MATCH (b:ClassNode {{class_id: '{to_id}'}})
        CREATE (a)-[r:{rel_name} {{
            edge_id: '{edge_id}',
            cardinality: '{cardinality.value}',
            traversal_depth_limit: 6,
            is_bidirectional: false,
            propagate_changes: false,
            confidence: 1.0,
            is_auto_detected: false,
            observation_count: 0,
            status: 'active'
        }}]->(b)
    """)


def seed_hierarchy_edge(mg: MemgraphConnection, child_id: UUID, parent_id: UUID):
    mg.execute(f"""
        MATCH (child:ClassNode {{class_id: '{child_id}'}})
        MATCH (parent:ClassNode {{class_id: '{parent_id}'}})
        MERGE (child)-[:EXTENDS]->(parent)
    """)


def write_seed_event(ts: TimescaleConnection, entity_id: UUID):
    after = json.dumps({
        "seeded_classes": [
            "MovingObject", "Aircraft", "Vessel",
            "Location", "Event", "Organization"
        ]
    })
    ts.execute("""
        INSERT INTO ontology_change_events
            (event_id, event_type, entity_id, timestamp, severity,
             before_state, after_state, triggered_by, rolled_back)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
    """, (
        str(uuid4()),
        ChangeEventType.CLASS_ADDED.value,
        str(entity_id),
        datetime.utcnow(),
        ChangeSeverity.INFO.value,
        json.dumps({}),
        after,
        ChangeTriggeredBy.HUMAN.value,
        False,
    ))


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

def main():
    print("[FOUNDRY] Connecting to all services...")

    mg  = MemgraphConnection()
    ts  = TimescaleConnection()
    qd  = QdrantConnection()
    rd  = RedisConnection()
    mio = MinioConnection()

    # ── Connection checks ────────────────────────────────────────────────────
    services = [
        ("Memgraph",    mg),
        ("TimescaleDB", ts),
        ("Qdrant",      qd),
        ("Redis",       rd),
        ("MinIO",       mio),
    ]
    for label, conn in services:
        ok = conn.test_connection()
        if not ok:
            print(f"[FOUNDRY] {label:<13} ✗  UNREACHABLE — run: docker compose up -d")
            sys.exit(1)
        print(f"[FOUNDRY] {label:<13} ✓")

    # ── Bootstrap schema / buckets ───────────────────────────────────────────
    ts.ensure_schema()
    qd.ensure_collection()
    mio.ensure_bucket()

    # ── Wipe existing seed nodes so script is idempotent ─────────────────────
    mg.execute("MATCH (n:ClassNode) DETACH DELETE n")
    mg.execute("MATCH (n:PropertyDescriptor) DETACH DELETE n")

    print("[FOUNDRY] Seeding base ontology...")

    # ── 1. MovingObject (root) ────────────────────────────────────────────────
    seed_class(mg, ID_MOVING_OBJECT, "MovingObject", "moving_object",
               parent_id=None, is_auto_generated=False)
    print("[FOUNDRY] Created class: MovingObject (v1)")

    # ── 2. Aircraft ───────────────────────────────────────────────────────────
    seed_class(mg, ID_AIRCRAFT, "Aircraft", "aircraft",
               parent_id=ID_MOVING_OBJECT, is_auto_generated=False)
    seed_hierarchy_edge(mg, ID_AIRCRAFT, ID_MOVING_OBJECT)
    aircraft_props = [
        ("icao24",         "icao24",         "identifier",           PropertyType.STRING),
        ("callsign",       "callsign",        "label",                PropertyType.STRING),
        ("latitude",       "latitude",        "spatial.lat",          PropertyType.FLOAT, "longitude"),
        ("longitude",      "longitude",       "spatial.lon",          PropertyType.FLOAT, "latitude"),
        ("altitude",       "altitude",        "measurement.altitude", PropertyType.FLOAT),
        ("velocity",       "velocity",        "measurement.velocity", PropertyType.FLOAT),
        ("on_ground",      "on_ground",       "state.boolean",        PropertyType.BOOL),
        ("origin_country", "origin_country",  "attribute.country",    PropertyType.STRING),
    ]
    for p in aircraft_props:
        paired = p[4] if len(p) > 4 else None
        seed_property(mg, ID_AIRCRAFT, p[0], p[1], p[2], p[3], paired_raw=paired)
    wire_paired_props(mg, ID_AIRCRAFT)
    print("[FOUNDRY] Created class: Aircraft (v1) — 8 properties")

    # ── 3. Vessel ─────────────────────────────────────────────────────────────
    seed_class(mg, ID_VESSEL, "Vessel", "vessel",
               parent_id=ID_MOVING_OBJECT, is_auto_generated=False)
    seed_hierarchy_edge(mg, ID_VESSEL, ID_MOVING_OBJECT)
    vessel_props = [
        ("mmsi",      "mmsi",      "identifier",           PropertyType.STRING),
        ("ship_name", "ship_name", "label",                PropertyType.STRING),
        ("latitude",  "latitude",  "spatial.lat",          PropertyType.FLOAT, "longitude"),
        ("longitude", "longitude", "spatial.lon",          PropertyType.FLOAT, "latitude"),
        ("speed",     "speed",     "measurement.velocity", PropertyType.FLOAT),
        ("status",    "status",    "state.string",         PropertyType.STRING),
        ("flag",      "flag",      "attribute.country",    PropertyType.STRING),
    ]
    for p in vessel_props:
        paired = p[4] if len(p) > 4 else None
        seed_property(mg, ID_VESSEL, p[0], p[1], p[2], p[3], paired_raw=paired)
    wire_paired_props(mg, ID_VESSEL)
    print("[FOUNDRY] Created class: Vessel (v1) — 7 properties")

    # ── 4. Location ───────────────────────────────────────────────────────────
    seed_class(mg, ID_LOCATION, "Location", "location",
               parent_id=None, is_auto_generated=False)
    location_props = [
        ("name",          "name",          "label",              PropertyType.STRING),
        ("latitude",      "latitude",      "spatial.lat",        PropertyType.FLOAT, "longitude"),
        ("longitude",     "longitude",     "spatial.lon",        PropertyType.FLOAT, "latitude"),
        ("location_type", "location_type", "attribute.category", PropertyType.STRING),
    ]
    for p in location_props:
        paired = p[4] if len(p) > 4 else None
        seed_property(mg, ID_LOCATION, p[0], p[1], p[2], p[3], paired_raw=paired)
    wire_paired_props(mg, ID_LOCATION)
    print("[FOUNDRY] Created class: Location (v1) — 4 properties")

    # ── 5. Event ──────────────────────────────────────────────────────────────
    seed_class(mg, ID_EVENT, "Event", "event",
               parent_id=None, is_auto_generated=False)
    event_props = [
        ("event_id_src", "event_id_src", "identifier",        PropertyType.STRING),
        ("event_type",   "event_type",   "attribute.category", PropertyType.STRING),
        ("timestamp",    "timestamp",    "temporal.datetime",  PropertyType.DATETIME),
        ("severity",     "severity",     "attribute.severity", PropertyType.STRING),
        ("description",  "description",  "attribute.text",     PropertyType.STRING),
    ]
    for p in event_props:
        seed_property(mg, ID_EVENT, p[0], p[1], p[2], p[3])
    print("[FOUNDRY] Created class: Event (v1) — 5 properties")

    # ── 6. Organization ───────────────────────────────────────────────────────
    seed_class(mg, ID_ORGANIZATION, "Organization", "organization",
               parent_id=None, is_auto_generated=False)
    org_props = [
        ("org_id",   "org_id",   "identifier",        PropertyType.STRING),
        ("name",     "name",     "label",              PropertyType.STRING),
        ("country",  "country",  "attribute.country",  PropertyType.STRING),
        ("org_type", "org_type", "attribute.category", PropertyType.STRING),
    ]
    for p in org_props:
        seed_property(mg, ID_ORGANIZATION, p[0], p[1], p[2], p[3])
    print("[FOUNDRY] Created class: Organization (v1) — 4 properties")

    # ── Relationships ─────────────────────────────────────────────────────────
    seed_edge(mg, ID_AIRCRAFT, ID_LOCATION,     "DEPARTED_FROM",   EdgeCardinality.MANY_TO_ONE)
    seed_edge(mg, ID_AIRCRAFT, ID_ORGANIZATION, "OPERATED_BY",     EdgeCardinality.MANY_TO_ONE)
    seed_edge(mg, ID_AIRCRAFT, ID_LOCATION,     "FLEW_OVER",       EdgeCardinality.MANY_TO_MANY)
    seed_edge(mg, ID_VESSEL,   ID_LOCATION,     "DOCKED_AT",       EdgeCardinality.MANY_TO_ONE)
    seed_edge(mg, ID_VESSEL,   ID_ORGANIZATION, "REGISTERED_TO",   EdgeCardinality.MANY_TO_ONE)
    seed_edge(mg, ID_EVENT,    ID_LOCATION,     "OCCURRED_AT",     EdgeCardinality.MANY_TO_ONE)
    seed_edge(mg, ID_EVENT,    ID_ORGANIZATION, "INVOLVES",        EdgeCardinality.MANY_TO_MANY)
    print("[FOUNDRY] Created relationships: 7")

    # ── PostgreSQL event log ──────────────────────────────────────────────────
    write_seed_event(ts, ID_AIRCRAFT)
    print("[FOUNDRY] OntologyChangeEvent written to PostgreSQL")

    print("[FOUNDRY] Ontology seeded successfully. Version: 1")


if __name__ == "__main__":
    main()
