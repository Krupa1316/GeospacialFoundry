"""
Runs Stage 2 gate sequence.

Gate 1: health check
Gate 2: seed ontology
Gate 3: conflict simulation gate
Gate 4: rescue simulation gate
Gate 5: query ontology smoke check
Gate 6: embedding collection smoke check
Gate 7: stage-2 final state verification
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import QdrantConnection
from scripts.gate3_check import run_gate as run_gate3
from scripts.gate4_check import run_gate as run_gate4
from scripts.health_check import run as run_health
from scripts.query_ontology import main as run_query
from scripts.seed_ontology import main as run_seed
from scripts.verify_stage2_state import verify


def run_gate5_query() -> bool:
    run_query()
    return True


def run_gate6_vector_smoke() -> bool:
    qd = QdrantConnection()
    client = qd.get_client()
    collection_info = client.get_collection("ontology_embeddings")
    _ = collection_info.points_count
    return True


def run_gate7_state_verify() -> bool:
    passed, details = verify()
    print("[GATE-7] details:", details)
    return passed


def main():
    gates = [
        ("Gate 1", "Health check", run_health),
        ("Gate 2", "Seed ontology", run_seed),
        ("Gate 3", "Conflict simulation", run_gate3),
        ("Gate 4", "Rescue simulation", run_gate4),
        ("Gate 5", "Query smoke", run_gate5_query),
        ("Gate 6", "Vector smoke", run_gate6_vector_smoke),
        ("Gate 7", "Final state verify", run_gate7_state_verify),
    ]

    results = []
    for gate_id, name, fn in gates:
        print(f"\n[{gate_id}] {name}...")
        try:
            result = fn()
            ok = result if isinstance(result, bool) else True
        except Exception as exc:
            print(f"[{gate_id}] FAIL with exception: {exc}")
            ok = False
        results.append((gate_id, name, ok))
        print(f"[{gate_id}] {'PASS' if ok else 'FAIL'}")
        if not ok:
            break

    print("\n[STAGE-2] Gate summary")
    for gate_id, name, ok in results:
        print(f"- {gate_id} {name:<24} {'PASS' if ok else 'FAIL'}")

    all_passed = all(ok for _, _, ok in results) and len(results) == len(gates)
    if all_passed:
        print("[STAGE-2] ALL GATES PASSED")
        sys.exit(0)

    print("[STAGE-2] GATE RUN FAILED")
    sys.exit(1)


if __name__ == "__main__":
    main()
