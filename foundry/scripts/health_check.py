"""
foundry/scripts/health_check.py
Tests all 5 connections and prints status exactly per spec format.

Usage:
    cd foundry
    python scripts/health_check.py
"""

import sys
import os

# Allow imports from foundry root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import (
    MemgraphConnection,
    TimescaleConnection,
    QdrantConnection,
    RedisConnection,
    MinioConnection,
)

SERVICES = [
    ("Memgraph",    "bolt://localhost:7688",  MemgraphConnection),
    ("TimescaleDB", "localhost:5434",         TimescaleConnection),
    ("Qdrant",      "localhost:6335",         QdrantConnection),
    ("Redis",       "localhost:6380",         RedisConnection),
    ("MinIO",       "localhost:9002",         MinioConnection),
]

def run():
    print("[FOUNDRY HEALTH CHECK]")
    all_ok = True

    for name, address, ConnClass in SERVICES:
        conn = ConnClass()
        ok = conn.test_connection()
        if ok:
            print(f"{name:<13} {address:<28} \u2713  LIVE")
        else:
            all_ok = False
            compose_svc = name.lower()
            print(
                f"{name:<13} {address:<28} \u2717  UNREACHABLE "
                f"-- run: docker compose up -d {compose_svc}"
            )

    print()
    if all_ok:
        print("All services operational.")
    else:
        print("One or more services are down. Run: docker compose up -d")

    return all_ok


if __name__ == "__main__":
    ok = run()
    sys.exit(0 if ok else 1)
