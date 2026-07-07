"""
foundry/scripts/calibration.py
Track C: Threshold calibration for the boundary detector.

Runs a grid search over structural_weight, semantic_weight, and decision thresholds.
Uses a synthetic calibration dataset with known expected outcomes.
Outputs the optimal operating point.

Usage:
    cd foundry
    python scripts/calibration.py
"""
from __future__ import annotations

import json
import os
import sys
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, QdrantConnection, TimescaleConnection
from core.enums import BoundaryDecision, FingerprintAction, PropertyType, ClassifierTier
from core.models import FingerprintResult
from boundary.overlap import normalize_field_name, structural_overlap, semantic_overlap, combined_overlap


# ─────────────────────────────────────────────────────────────────────────────
# Calibration dataset: synthetic scenarios with expected boundary decisions
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class CalibrationScenario:
    name: str
    description: str
    fingerprints: list[FingerprintResult]
    expected_decision: BoundaryDecision
    expected_class: str | None  # None = no specific target


def _fp(field: str, sem: str, ptype: PropertyType = PropertyType.STRING,
        conf: float = 0.92) -> FingerprintResult:
    return FingerprintResult(
        raw_field=field, raw_value_sample="sample",
        inferred_type=ptype, semantic_tag=sem,
        action=FingerprintAction.WRITE,
        classifier_tier=ClassifierTier.RULE, confidence=conf,
    )


CALIBRATION_DATASET: list[CalibrationScenario] = [
    # ── Should EXTEND Vessel (high field overlap) ──
    CalibrationScenario(
        name="ais_standard_vessel",
        description="Standard AIS record — should match Vessel with high overlap",
        fingerprints=[
            _fp("mmsi", "identifier"), _fp("ship_name", "label"),
            _fp("latitude", "spatial.lat", PropertyType.FLOAT),
            _fp("longitude", "spatial.lon", PropertyType.FLOAT),
            _fp("speed", "measurement.velocity", PropertyType.FLOAT),
            _fp("status", "attribute.category"),
            _fp("flag", "attribute.country"),
        ],
        expected_decision=BoundaryDecision.EXTEND_EXISTING,
        expected_class="Vessel",
    ),
    # ── Should EXTEND Aircraft (high field overlap) ──
    CalibrationScenario(
        name="adsb_standard_aircraft",
        description="Standard ADS-B record — should match Aircraft",
        fingerprints=[
            _fp("icao24", "identifier"), _fp("callsign", "label"),
            _fp("latitude", "spatial.lat", PropertyType.FLOAT),
            _fp("longitude", "spatial.lon", PropertyType.FLOAT),
            _fp("altitude", "measurement.altitude", PropertyType.FLOAT),
            _fp("velocity", "measurement.velocity", PropertyType.FLOAT),
            _fp("on_ground", "state.boolean", PropertyType.BOOL),
        ],
        expected_decision=BoundaryDecision.EXTEND_EXISTING,
        expected_class="Aircraft",
    ),
    # ── Should CREATE_NEW (no field overlap with anything) ──
    CalibrationScenario(
        name="weather_station",
        description="Weather station data — no matching class",
        fingerprints=[
            _fp("station_id", "identifier"),
            _fp("temperature_c", "measurement.temperature", PropertyType.FLOAT, 0.85),
            _fp("humidity_pct", "measurement.humidity", PropertyType.FLOAT, 0.85),
            _fp("wind_speed_kn", "measurement.wind", PropertyType.FLOAT, 0.82),
            _fp("barometric_pressure", "measurement.pressure", PropertyType.FLOAT, 0.80),
        ],
        expected_decision=BoundaryDecision.CREATE_NEW,
        expected_class=None,
    ),
    # ── Should QUARANTINE (ambiguous partial overlap) ──
    CalibrationScenario(
        name="ambiguous_moving_object",
        description="Partial overlap with multiple classes — should quarantine",
        fingerprints=[
            _fp("latitude", "spatial.lat", PropertyType.FLOAT),
            _fp("longitude", "spatial.lon", PropertyType.FLOAT),
            _fp("speed", "measurement.velocity", PropertyType.FLOAT),
        ],
        expected_decision=BoundaryDecision.QUARANTINE,
        expected_class=None,
    ),
    # ── Should EXTEND Location ──
    CalibrationScenario(
        name="poi_location",
        description="Point of interest — should extend Location",
        fingerprints=[
            _fp("name", "label"),
            _fp("latitude", "spatial.lat", PropertyType.FLOAT),
            _fp("longitude", "spatial.lon", PropertyType.FLOAT),
            _fp("location_type", "attribute.category"),
        ],
        expected_decision=BoundaryDecision.EXTEND_EXISTING,
        expected_class="Location",
    ),
    # ── Should EXTEND Event ──
    CalibrationScenario(
        name="incident_event",
        description="Incident report — should extend Event",
        fingerprints=[
            _fp("event_id_src", "identifier"),
            _fp("event_type", "attribute.category"),
            _fp("timestamp", "temporal.datetime", PropertyType.DATETIME),
            _fp("severity", "attribute.severity"),
            _fp("description", "attribute.text"),
        ],
        expected_decision=BoundaryDecision.EXTEND_EXISTING,
        expected_class="Event",
    ),
    # ── Should CREATE_NEW (satellite data — novel domain) ──
    CalibrationScenario(
        name="satellite_telemetry",
        description="Satellite telemetry — no matching class at all",
        fingerprints=[
            _fp("norad_id", "identifier"),
            _fp("tle_line1", "attribute.text", conf=0.70),
            _fp("apogee_km", "measurement.altitude", PropertyType.FLOAT, 0.75),
            _fp("perigee_km", "measurement.altitude", PropertyType.FLOAT, 0.75),
            _fp("inclination_deg", "measurement.angle", PropertyType.FLOAT, 0.72),
            _fp("period_min", "temporal.duration", PropertyType.FLOAT, 0.68),
        ],
        expected_decision=BoundaryDecision.CREATE_NEW,
        expected_class=None,
    ),
]


# ─────────────────────────────────────────────────────────────────────────────
# Grid search
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class ThresholdSet:
    extend_existing: float
    create_new: float
    merge_candidate: float
    quarantine_low: float
    structural_weight: float
    semantic_weight: float


def evaluate_thresholds(
    ts: ThresholdSet,
    precalculated_overlaps: list[dict],
) -> dict[str, Any]:
    """Run all calibration scenarios under a given threshold set using precalculated overlaps."""
    correct = 0
    total = len(precalculated_overlaps)
    results = []

    for item in precalculated_overlaps:
        scenario = item["scenario"]
        overlaps = item["class_overlaps"]

        best_id = None
        best_score = 0.0
        best_name = None

        for class_name, (struct, sem) in overlaps.items():
            comb = (struct * ts.structural_weight) + (sem * ts.semantic_weight)
            if comb > best_score:
                best_score = comb
                best_name = class_name

        # Decide
        if best_score >= ts.merge_candidate:
            decision = BoundaryDecision.MERGE_CLASSES
        elif best_score >= ts.extend_existing:
            decision = BoundaryDecision.EXTEND_EXISTING
        elif best_score < ts.create_new:
            decision = BoundaryDecision.CREATE_NEW
        else:
            decision = BoundaryDecision.QUARANTINE

        match = decision == scenario.expected_decision
        if match and scenario.expected_class and best_name:
            match = best_name == scenario.expected_class
        if match:
            correct += 1

        results.append({
            "scenario": scenario.name,
            "expected": scenario.expected_decision.value,
            "got": decision.value,
            "target_class": best_name,
            "score": round(best_score, 4),
            "correct": match,
        })

    accuracy = correct / total if total > 0 else 0.0
    return {
        "accuracy": round(accuracy, 4),
        "correct": correct,
        "total": total,
        "thresholds": {
            "extend": ts.extend_existing,
            "create": ts.create_new,
            "merge": ts.merge_candidate,
            "structural_w": ts.structural_weight,
            "semantic_w": ts.semantic_weight,
        },
        "results": results,
    }


def run_grid_search(mg: MemgraphConnection) -> dict[str, Any]:
    """Grid search over threshold and weight combinations."""
    # Precalculate overlaps
    print("[CALIBRATION] Precalculating overlaps to speed up grid search...")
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
    print("[CALIBRATION] Precalculation complete.")

    best_result = None
    best_accuracy = -1.0
    all_runs = []

    # Grid ranges
    struct_weights = [0.5, 0.6, 0.7, 0.8]
    extend_thresholds = [0.55, 0.60, 0.65, 0.70, 0.75]
    create_thresholds = [0.25, 0.30, 0.35, 0.40]

    total_combos = len(struct_weights) * len(extend_thresholds) * len(create_thresholds)
    print(f"[CALIBRATION] Running grid search: {total_combos} combinations")

    for sw in struct_weights:
        sem_w = round(1.0 - sw, 2)
        for ext in extend_thresholds:
            for cre in create_thresholds:
                ts = ThresholdSet(
                    extend_existing=ext,
                    create_new=cre,
                    merge_candidate=0.85,
                    quarantine_low=cre,
                    structural_weight=sw,
                    semantic_weight=sem_w,
                )
                result = evaluate_thresholds(ts, precalc)
                all_runs.append(result)
                if result["accuracy"] > best_accuracy:
                    best_accuracy = result["accuracy"]
                    best_result = result

    print(f"[CALIBRATION] Best accuracy: {best_accuracy:.2%}")
    print(f"[CALIBRATION] Optimal thresholds: {best_result['thresholds']}")

    # Save profile
    profile_path = os.path.join(os.path.dirname(__file__), "..", "reports",
                                f"calibration_profile_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json")
    os.makedirs(os.path.dirname(profile_path), exist_ok=True)
    with open(profile_path, "w") as f:
        json.dump({
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "best": best_result,
            "total_combinations": total_combos,
            "all_runs_summary": [
                {"accuracy": r["accuracy"], "thresholds": r["thresholds"]}
                for r in sorted(all_runs, key=lambda x: x["accuracy"], reverse=True)[:10]
            ],
        }, f, indent=2)
    print(f"[CALIBRATION] Profile saved: {profile_path}")

    return best_result


def main():
    print("=" * 50)
    print("FOUNDRY — Track C: Threshold Calibration")
    print("=" * 50)

    mg = MemgraphConnection()
    if not mg.test_connection():
        print("[CALIBRATION] Memgraph unreachable. Run: docker compose up -d")
        sys.exit(1)

    best = run_grid_search(mg)

    print("\n── Detailed results for optimal thresholds ──")
    for r in best["results"]:
        status = "✓" if r["correct"] else "✗"
        print(
            f"  {status} {r['scenario']:<30} expected={r['expected']:<18} "
            f"got={r['got']:<18} target={r['target_class']}  score={r['score']:.4f}"
        )

    print(f"\n[CALIBRATION] Overall accuracy: {best['accuracy']:.2%} ({best['correct']}/{best['total']})")
    print("[CALIBRATION] Track C calibration complete.")


if __name__ == "__main__":
    main()
