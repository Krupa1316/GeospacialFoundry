"""
foundry/scripts/gate18_check.py
G18: Calibration stability gate.

Gate criteria:
  1) Best calibration accuracy >= 0.70
  2) Top-3 calibration run accuracy spread <= 0.10
  3) Held-out scenario accuracy >= 0.60

Usage:
    cd foundry
    python scripts/gate18_check.py
"""
from __future__ import annotations

import glob
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MemgraphConnection
from core.enums import BoundaryDecision, FingerprintAction, PropertyType, ClassifierTier
from core.models import FingerprintResult
from boundary.overlap import normalize_field_name, structural_overlap, semantic_overlap


@dataclass
class HeldOutScenario:
    name: str
    fingerprints: list[FingerprintResult]
    expected_decision: BoundaryDecision
    expected_class: str | None


def _fp(field: str, sem: str, ptype: PropertyType = PropertyType.STRING, conf: float = 0.9) -> FingerprintResult:
    return FingerprintResult(
        raw_field=field,
        raw_value_sample="sample",
        inferred_type=ptype,
        semantic_tag=sem,
        action=FingerprintAction.WRITE,
        classifier_tier=ClassifierTier.RULE,
        confidence=conf,
    )


HELD_OUT_DATASET: list[HeldOutScenario] = [
    HeldOutScenario(
        name="heldout_vessel_rename",
        fingerprints=[
            _fp("vessel_id", "identifier"),
            _fp("ship_label", "label"),
            _fp("lat", "spatial.lat", PropertyType.FLOAT),
            _fp("lon", "spatial.lon", PropertyType.FLOAT),
            _fp("knots", "measurement.velocity", PropertyType.FLOAT),
            _fp("flag_state", "attribute.country"),
        ],
        expected_decision=BoundaryDecision.EXTEND_EXISTING,
        expected_class="Vessel",
    ),
    HeldOutScenario(
        name="heldout_weather_buoy",
        fingerprints=[
            _fp("buoy_id", "identifier"),
            _fp("sea_temp", "measurement.temperature", PropertyType.FLOAT, 0.82),
            _fp("salinity", "measurement.salinity", PropertyType.FLOAT, 0.82),
            _fp("wave_height", "measurement.height", PropertyType.FLOAT, 0.80),
        ],
        expected_decision=BoundaryDecision.CREATE_NEW,
        expected_class=None,
    ),
    HeldOutScenario(
        name="heldout_event_bulletin",
        fingerprints=[
            _fp("event_id_src", "identifier"),
            _fp("event_type", "attribute.category"),
            _fp("timestamp", "temporal.datetime", PropertyType.DATETIME),
            _fp("description", "attribute.text"),
        ],
        expected_decision=BoundaryDecision.EXTEND_EXISTING,
        expected_class="Event",
    ),
    HeldOutScenario(
        name="heldout_sparse_motion",
        fingerprints=[
            _fp("latitude", "spatial.lat", PropertyType.FLOAT),
            _fp("longitude", "spatial.lon", PropertyType.FLOAT),
        ],
        expected_decision=BoundaryDecision.QUARANTINE,
        expected_class=None,
    ),
]


def _run_calibration() -> tuple[int, str]:
    script_path = os.path.join(os.path.dirname(__file__), "calibration.py")
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env.setdefault("PYTHONIOENCODING", "utf-8")
    proc = subprocess.run(
        [sys.executable, "-X", "utf8", script_path],
        cwd=os.path.join(os.path.dirname(__file__), ".."),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
        timeout=360,
    )
    return proc.returncode, (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")


def _extract_profile_path(calibration_output: str) -> str | None:
    marker = "[CALIBRATION] Profile saved:"
    for line in calibration_output.splitlines():
        if marker in line:
            return line.split(marker, 1)[1].strip()
    return None


def _latest_profile_path(reports_dir: str) -> str | None:
    matches = sorted(glob.glob(os.path.join(reports_dir, "calibration_profile_*.json")))
    return matches[-1] if matches else None


def _evaluate_heldout(thresholds: dict[str, float], mg: MemgraphConnection) -> dict[str, Any]:
    classes = mg.fetch(
        """
        MATCH (c:ClassNode) WHERE c.status = 'active'
        RETURN c.class_id AS class_id, c.name AS name
        """
    )
    class_props: dict[str, list[dict]] = {}
    for c in classes:
        class_props[c["class_id"]] = mg.fetch(f"""
            MATCH (c:ClassNode {{class_id: '{c['class_id']}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
            RETURN p.canonical_name AS canonical_name, p.raw_name AS raw_name,
                   p.semantic_tag AS semantic_tag, p.confidence AS confidence
        """)

    correct = 0
    results = []
    for scenario in HELD_OUT_DATASET:
        incoming_fields = [normalize_field_name(fp.raw_field) for fp in scenario.fingerprints]
        best_score = 0.0
        best_name = None
        for c in classes:
            cid = c["class_id"]
            struct = structural_overlap(incoming_fields, UUID(cid), class_props.get(cid, []))
            sem = semantic_overlap(scenario.fingerprints, UUID(cid))
            combined = (struct * thresholds["structural_w"]) + (sem * thresholds["semantic_w"])
            if combined > best_score:
                best_score = combined
                best_name = c["name"]

        if best_score >= thresholds["merge"]:
            decision = BoundaryDecision.MERGE_CLASSES
        elif best_score >= thresholds["extend"]:
            decision = BoundaryDecision.EXTEND_EXISTING
        elif best_score < thresholds["create"]:
            decision = BoundaryDecision.CREATE_NEW
        else:
            decision = BoundaryDecision.QUARANTINE

        is_match = decision == scenario.expected_decision
        if is_match and scenario.expected_class and best_name:
            is_match = best_name == scenario.expected_class
        if is_match:
            correct += 1

        results.append({
            "scenario": scenario.name,
            "expected": scenario.expected_decision.value,
            "got": decision.value,
            "target_class": best_name,
            "score": round(best_score, 4),
            "correct": is_match,
        })

    accuracy = correct / len(HELD_OUT_DATASET) if HELD_OUT_DATASET else 0.0
    return {
        "accuracy": round(accuracy, 4),
        "correct": correct,
        "total": len(HELD_OUT_DATASET),
        "results": results,
    }


def main() -> int:
    print("=" * 58)
    print("FOUNDRY — G18 Calibration Stability Gate")
    print("=" * 58)

    calibration_code, calibration_output = _run_calibration()
    if calibration_code != 0:
        print("[G18 FAIL] calibration.py failed; cannot evaluate stability")
        print(calibration_output[-1500:])
        return 1

    reports_dir = os.path.join(os.path.dirname(__file__), "..", "reports")
    profile_path = _extract_profile_path(calibration_output) or _latest_profile_path(reports_dir)
    if not profile_path or not os.path.exists(profile_path):
        print("[G18 FAIL] Could not locate calibration profile JSON")
        return 1

    with open(profile_path, "r", encoding="utf-8") as f:
        profile = json.load(f)

    best = profile.get("best", {})
    thresholds = best.get("thresholds", {})
    best_accuracy = float(best.get("accuracy", 0.0))
    top_runs = profile.get("all_runs_summary", [])
    top3 = [float(r.get("accuracy", 0.0)) for r in top_runs[:3]]
    top3_spread = (max(top3) - min(top3)) if len(top3) >= 2 else 0.0

    required_threshold_keys = {"extend", "create", "merge", "structural_w", "semantic_w"}
    if not required_threshold_keys.issubset(set(thresholds.keys())):
        print("[G18 FAIL] calibration profile missing required threshold keys")
        return 1

    mg = MemgraphConnection()
    if not mg.test_connection():
        print("[G18 FAIL] Memgraph unreachable")
        return 1

    heldout = _evaluate_heldout(thresholds, mg)
    heldout_accuracy = float(heldout["accuracy"])

    best_ok = best_accuracy >= 0.70
    spread_ok = top3_spread <= 0.10
    heldout_ok = heldout_accuracy >= 0.60
    passed = best_ok and spread_ok and heldout_ok

    print(f"[G18] Calibration profile: {profile_path}")
    print(f"[G18] Best accuracy: {best_accuracy:.2%} (required >= 70.00%)")
    print(f"[G18] Top-3 spread: {top3_spread:.2%} (required <= 10.00%)")
    print(f"[G18] Held-out accuracy: {heldout_accuracy:.2%} ({heldout['correct']}/{heldout['total']})")
    for item in heldout["results"]:
        status = "✓" if item["correct"] else "✗"
        print(
            f"  {status} {item['scenario']:<24} expected={item['expected']:<16} "
            f"got={item['got']:<16} target={item['target_class']} score={item['score']:.4f}"
        )

    out = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "profile_path": profile_path,
        "best_accuracy": best_accuracy,
        "top3_spread": round(top3_spread, 4),
        "heldout": heldout,
        "checks": {
            "best_accuracy_ok": best_ok,
            "top3_spread_ok": spread_ok,
            "heldout_accuracy_ok": heldout_ok,
        },
        "g18_pass": passed,
    }

    os.makedirs(reports_dir, exist_ok=True)
    out_path = os.path.join(
        reports_dir,
        f"gate18_stability_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json",
    )
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"[G18] Report saved: {out_path}")

    if passed:
        print("[G18 PASS] Calibration stability requirements satisfied ✓")
        return 0
    print("[G18 FAIL] Calibration stability requirements not met ✗")
    return 1


if __name__ == "__main__":
    sys.exit(main())
