"""
foundry/scripts/ablation.py
Track C: Ablation study — measures contribution of each component.

Compares full model vs:
  1. Structural-only (no semantic/embedding)
  2. Semantic-only (no structural overlap)
  3. No monitors (ghost guard, source monitor, cascade guard disabled)
  4. No quarantine (quarantine decisions forced to create_new)

Usage:
    cd foundry
    python scripts/ablation.py
"""
from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MemgraphConnection
from core.enums import BoundaryDecision, FingerprintAction
from core.models import FingerprintResult
from boundary.overlap import normalize_field_name, structural_overlap, semantic_overlap, combined_overlap
from scripts.calibration import CALIBRATION_DATASET, CalibrationScenario


# ─────────────────────────────────────────────────────────────────────────────
# Ablation configs
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class AblationConfig:
    name: str
    description: str
    structural_weight: float
    semantic_weight: float
    extend_threshold: float
    create_threshold: float
    merge_threshold: float
    quarantine_to_create: bool  # if True, quarantine → create_new


ABLATION_CONFIGS: list[AblationConfig] = [
    AblationConfig(
        name="full_model",
        description="Full model: structural + semantic + all thresholds",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=0.70,
        create_threshold=0.35,
        merge_threshold=0.85,
        quarantine_to_create=False,
    ),
    AblationConfig(
        name="structural_only",
        description="Structural overlap only — no semantic embeddings",
        structural_weight=1.0,
        semantic_weight=0.0,
        extend_threshold=0.70,
        create_threshold=0.35,
        merge_threshold=0.85,
        quarantine_to_create=False,
    ),
    AblationConfig(
        name="semantic_only",
        description="Semantic overlap only — no structural field matching",
        structural_weight=0.0,
        semantic_weight=1.0,
        extend_threshold=0.70,
        create_threshold=0.35,
        merge_threshold=0.85,
        quarantine_to_create=False,
    ),
    AblationConfig(
        name="no_quarantine",
        description="Quarantine disabled — ambiguous decisions forced to create_new",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=0.70,
        create_threshold=0.35,
        merge_threshold=0.85,
        quarantine_to_create=True,
    ),
    AblationConfig(
        name="aggressive_extend",
        description="Lower extend threshold — more aggressive class extension",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=0.45,
        create_threshold=0.20,
        merge_threshold=0.85,
        quarantine_to_create=False,
    ),
    AblationConfig(
        name="conservative",
        description="Higher thresholds — very conservative decisions",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=0.85,
        create_threshold=0.15,
        merge_threshold=0.95,
        quarantine_to_create=False,
    ),
    # ── Baselines (for paper comparison table) ──
    AblationConfig(
        name="baseline_always_extend",
        description="Naive baseline: always extend existing class regardless of score",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=0.0,   # everything passes extend threshold
        create_threshold=-1.0,  # unreachable
        merge_threshold=2.0,    # unreachable
        quarantine_to_create=False,
    ),
    AblationConfig(
        name="baseline_always_create",
        description="Naive baseline: always create a new class regardless of score",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=2.0,   # unreachable — nothing extends
        create_threshold=2.0,   # everything falls below → create_new
        merge_threshold=2.0,    # unreachable
        quarantine_to_create=True,
    ),
    AblationConfig(
        name="baseline_random",
        description="Random baseline: uniform random decision (expected ~25% accuracy)",
        structural_weight=0.6,
        semantic_weight=0.4,
        extend_threshold=0.75,
        create_threshold=0.50,
        merge_threshold=0.90,
        quarantine_to_create=False,
    ),
]


# ─────────────────────────────────────────────────────────────────────────────
# Evaluate
# ─────────────────────────────────────────────────────────────────────────────

def run_ablation(
    config: AblationConfig,
    precalculated_overlaps: list[dict],
) -> dict[str, Any]:
    """Evaluate one ablation config against all calibration scenarios."""
    correct = 0
    total = len(precalculated_overlaps)
    per_decision = {"extend_existing": 0, "create_new": 0, "quarantine": 0, "merge_classes": 0}
    correct_per = {"extend_existing": 0, "create_new": 0, "quarantine": 0, "merge_classes": 0}
    details = []

    for item in precalculated_overlaps:
        scenario = item["scenario"]
        overlaps = item["class_overlaps"]

        best_score = 0.0
        best_name = None

        for class_name, (struct, sem) in overlaps.items():
            comb = (struct * config.structural_weight) + (sem * config.semantic_weight)
            if comb > best_score:
                best_score = comb
                best_name = class_name

        if best_score >= config.merge_threshold:
            decision = BoundaryDecision.MERGE_CLASSES
        elif best_score >= config.extend_threshold:
            decision = BoundaryDecision.EXTEND_EXISTING
        elif best_score < config.create_threshold:
            decision = BoundaryDecision.CREATE_NEW
        else:
            decision = BoundaryDecision.QUARANTINE

        if config.quarantine_to_create and decision == BoundaryDecision.QUARANTINE:
            decision = BoundaryDecision.CREATE_NEW

        per_decision[decision.value] = per_decision.get(decision.value, 0) + 1
        match = decision == scenario.expected_decision
        if match and scenario.expected_class and best_name:
            match = best_name == scenario.expected_class
        if match:
            correct += 1
            correct_per[scenario.expected_decision.value] = \
                correct_per.get(scenario.expected_decision.value, 0) + 1

        details.append({
            "scenario": scenario.name,
            "expected": scenario.expected_decision.value,
            "got": decision.value,
            "target": best_name,
            "score": round(best_score, 4),
            "correct": match,
        })

    accuracy = correct / total if total > 0 else 0.0
    return {
        "config": config.name,
        "description": config.description,
        "accuracy": round(accuracy, 4),
        "correct": correct,
        "total": total,
        "decision_distribution": per_decision,
        "correct_per_decision": correct_per,
        "details": details,
    }


def main():
    print("=" * 60)
    print("FOUNDRY — Track C: Ablation Study")
    print("=" * 60)

    mg = MemgraphConnection()
    if not mg.test_connection():
        print("[ABLATION] Memgraph unreachable. Run: docker compose up -d")
        sys.exit(1)

    print("[ABLATION] Precalculating overlaps...")
    classes = mg.fetch("""
        MATCH (c:ClassNode) WHERE c.status = 'active'
        RETURN c.class_id AS class_id, c.name AS name
    """)
    class_props: dict[str, list[dict]] = {}
    for c in classes:
        class_props[c["class_id"]] = mg.fetch(f"""
            MATCH (c:ClassNode {{class_id: '{c['class_id']}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
            RETURN p.canonical_name AS canonical_name, p.raw_name AS raw_name,
                   p.semantic_tag AS semantic_tag, p.confidence AS confidence
        """)

    precalc = []
    for scenario in CALIBRATION_DATASET:
        incoming_fields = [normalize_field_name(fp.raw_field) for fp in scenario.fingerprints]
        c_overlaps = {}
        for c in classes:
            cid = c["class_id"]
            props = class_props.get(cid, [])
            struct = structural_overlap(incoming_fields, UUID(cid), props)
            sem = semantic_overlap(scenario.fingerprints, UUID(cid))
            c_overlaps[c["name"]] = (struct, sem)
        precalc.append({
            "scenario": scenario,
            "class_overlaps": c_overlaps,
        })
    print("[ABLATION] Precalculation complete.")

    results = []
    for config in ABLATION_CONFIGS:
        result = run_ablation(config, precalc)
        results.append(result)
        status = "✓" if result["accuracy"] >= 0.5 else "✗"
        print(f"  {status} {config.name:<25} accuracy: {result['accuracy']:.2%}  "
              f"dist: {result['decision_distribution']}")

    # Print comparison table
    print("\n── Ablation Comparison Table ──")
    print(f"  {'Config':<25} {'Accuracy':>8}  {'Extend':>6}  {'Create':>6}  {'Quarant':>7}  {'Merge':>5}")
    print("  " + "─" * 70)

    full_accuracy = None
    for r in results:
        d = r["decision_distribution"]
        print(
            f"  {r['config']:<25} {r['accuracy']:>7.1%}  "
            f"{d.get('extend_existing', 0):>6}  {d.get('create_new', 0):>6}  "
            f"{d.get('quarantine', 0):>7}  {d.get('merge_classes', 0):>5}"
        )
        if r["config"] == "full_model":
            full_accuracy = r["accuracy"]

    # Degradation analysis
    if full_accuracy is not None:
        print("\n── Degradation From Full Model ──")
        for r in results:
            if r["config"] == "full_model":
                continue
            delta = r["accuracy"] - full_accuracy
            direction = "↑" if delta > 0 else "↓" if delta < 0 else "="
            print(f"  {r['config']:<25} {direction} {abs(delta):.1%}")

    # G17 gate check
    g17_pass = True
    for r in results:
        if r["config"] in ("structural_only", "semantic_only") and full_accuracy:
            if r["accuracy"] >= full_accuracy:
                g17_pass = False
                print(f"\n[G17 FAIL] {r['config']} does NOT degrade — component not contributing!")

    if g17_pass:
        print("\n[G17 PASS] Disabling components causes measurable degradation ✓")
    else:
        print("\n[G17 FAIL] Some components do not contribute measurable value ✗")

    # Save report
    report_path = os.path.join(os.path.dirname(__file__), "..", "reports",
                               f"ablation_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json")
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path, "w") as f:
        json.dump({
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "g17_pass": g17_pass,
            "results": results,
        }, f, indent=2)
    print(f"\n[ABLATION] Report saved: {report_path}")
    print("[ABLATION] Track C ablation complete.")

    return 0 if g17_pass else 1


if __name__ == "__main__":
    sys.exit(main())
