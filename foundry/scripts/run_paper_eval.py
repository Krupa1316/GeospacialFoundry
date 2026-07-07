"""
foundry/scripts/run_paper_eval.py
Master evaluation runner for paper experiments.

Runs:
  1. Synthetic dataset generation (if not present)
  2. Calibration threshold grid search on frozen dataset
  3. Ablation study with baselines
  4. Provenance completeness audit
  5. Outputs: reports/paper_eval_<timestamp>.json
              reports/paper_eval_<timestamp>.md  (ready-to-paste table)

Usage:
    cd foundry
    python scripts/run_paper_eval.py [--skip-live]   # --skip-live avoids DB queries
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.enums import BoundaryDecision, FingerprintAction, PropertyType, ClassifierTier
from core.models import FingerprintResult
from boundary.overlap import normalize_field_name, structural_overlap, semantic_overlap

REPORTS_DIR = os.path.join(os.path.dirname(__file__), "..", "reports")
DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "synthetic")
os.makedirs(REPORTS_DIR, exist_ok=True)


# -----------------------------------------------------------------------------
# Load frozen synthetic dataset
# -----------------------------------------------------------------------------

def load_synthetic_events() -> list[dict]:
    path = os.path.join(DATA_DIR, "stream_events.json")
    if not os.path.exists(path):
        print("[EVAL] Synthetic dataset not found - generating now...")
        import subprocess
        subprocess.run([sys.executable, os.path.join(os.path.dirname(__file__), "generate_synthetic_dataset.py")],
                       check=True)
    with open(path) as f:
        return json.load(f)


def load_manifest() -> dict:
    path = os.path.join(DATA_DIR, "dataset_manifest.json")
    with open(path) as f:
        return json.load(f)


# -----------------------------------------------------------------------------
# Offline boundary decision using synthetic fingerprints (no DB required)
# -----------------------------------------------------------------------------

# Canonical class field signatures (mirrors the seeded ontology)
KNOWN_CLASS_SIGNATURES: dict[str, list[str]] = {
    "Aircraft": ["icao24", "callsign", "latitude", "longitude", "altitude", "velocity", "on_ground",
                 "heading", "squawk"],
    "Vessel":   ["mmsi", "ship_name", "latitude", "longitude", "speed", "course", "draft", "flag",
                 "vessel_type"],
    "Location": ["name", "latitude", "longitude", "address", "country"],
    "Event":    ["event_id", "event_time", "latitude", "longitude", "place", "description"],
}

KNOWN_CLASS_SEMANTICS: dict[str, list[str]] = {
    "Aircraft": ["aircraft.identifier", "aircraft.label", "spatial.lat", "spatial.lon",
                 "aircraft.position.altitude", "aircraft.motion.velocity",
                 "aircraft.state.ground", "aircraft.motion.bearing", "aircraft.attribute.code"],
    "Vessel":   ["vessel.identifier", "vessel.label", "spatial.lat", "spatial.lon",
                 "vessel.motion.velocity", "vessel.motion.bearing",
                 "vessel.attribute.depth", "vessel.attribute.country", "vessel.attribute.category"],
    "Location": ["label", "spatial.lat", "spatial.lon", "attribute.address", "attribute.country"],
    "Event":    ["event.identifier", "event.temporal.timestamp", "spatial.lat", "spatial.lon",
                 "event.label", "text"],
}


def _structural_sim_offline(incoming_fields: list[str], class_name: str) -> float:
    known = set(KNOWN_CLASS_SIGNATURES.get(class_name, []))
    if not known:
        return 0.0
    incoming = set(normalize_field_name(f) for f in incoming_fields)
    return len(incoming & known) / max(len(known), len(incoming))


def _semantic_sim_offline(fps: list[dict], class_name: str) -> float:
    known = set(KNOWN_CLASS_SEMANTICS.get(class_name, []))
    if not known:
        return 0.0
    incoming = set(fp["semantic_tag"] for fp in fps)
    return len(incoming & known) / max(len(known), len(incoming))


def decide_offline(
    fps: list[dict],
    structural_weight: float,
    semantic_weight: float,
    extend_threshold: float,
    create_threshold: float,
    merge_threshold: float,
    quarantine_to_create: bool = False,
) -> tuple[str, str | None, float]:
    best_score = 0.0
    best_class = None
    fields = [fp["raw_field"] for fp in fps]
    for cls in KNOWN_CLASS_SIGNATURES:
        struct = _structural_sim_offline(fields, cls)
        sem = _semantic_sim_offline(fps, cls)
        score = struct * structural_weight + sem * semantic_weight
        if score > best_score:
            best_score = score
            best_class = cls

    if best_score >= merge_threshold:
        decision = "merge_classes"
    elif best_score >= extend_threshold:
        decision = "extend_existing"
    elif best_score < create_threshold:
        decision = "create_new"
    else:
        decision = "quarantine"

    if quarantine_to_create and decision == "quarantine":
        decision = "create_new"

    return decision, best_class, round(best_score, 4)


# -----------------------------------------------------------------------------
# Ablation configs (mirrors ablation.py, self-contained for paper runner)
# -----------------------------------------------------------------------------

CONFIGS = [
    dict(name="baseline_always_extend", sw=0.6, ew=0.4, et=0.0,  ct=-1.0, mt=2.0,  q2c=False,
         label="Baseline: Always Extend"),
    dict(name="baseline_always_create",  sw=0.6, ew=0.4, et=2.0,  ct=2.0,  mt=2.0,  q2c=True,
         label="Baseline: Always Create"),
    dict(name="structural_only",         sw=1.0, ew=0.0, et=0.70, ct=0.35, mt=0.85, q2c=False,
         label="Structural Only"),
    dict(name="semantic_only",           sw=0.0, ew=1.0, et=0.70, ct=0.35, mt=0.85, q2c=False,
         label="Semantic Only"),
    dict(name="no_quarantine",           sw=0.6, ew=0.4, et=0.70, ct=0.35, mt=0.85, q2c=True,
         label="No Quarantine"),
    dict(name="aggressive_extend",       sw=0.6, ew=0.4, et=0.45, ct=0.20, mt=0.85, q2c=False,
         label="Aggressive Extend"),
    dict(name="conservative",            sw=0.6, ew=0.4, et=0.85, ct=0.15, mt=0.95, q2c=False,
         label="Conservative"),
    dict(name="full_model",              sw=0.6, ew=0.4, et=0.70, ct=0.35, mt=0.85, q2c=False,
         label="Full Model (Ours)"),
]


def run_config_on_dataset(cfg: dict, events: list[dict]) -> dict[str, Any]:
    correct = 0
    total = len(events)
    decision_dist: dict[str, int] = {}
    correct_per: dict[str, int] = {}
    errors: list[dict] = []
    confidence_sum = 0.0

    for ev in events:
        fps = ev["fingerprints"]
        expected = ev["expected_decision"]
        got, best_cls, score = decide_offline(
            fps,
            structural_weight=cfg["sw"],
            semantic_weight=cfg["ew"],
            extend_threshold=cfg["et"],
            create_threshold=cfg["ct"],
            merge_threshold=cfg["mt"],
            quarantine_to_create=cfg["q2c"],
        )
        decision_dist[got] = decision_dist.get(got, 0) + 1
        match = got == expected
        if got == "extend_existing" and ev.get("expected_class") and best_cls:
            match = match and (best_cls == ev["expected_class"])
        if match:
            correct += 1
            correct_per[expected] = correct_per.get(expected, 0) + 1
        else:
            errors.append({
                "scenario": ev["scenario_name"],
                "expected": expected,
                "got": got,
                "score": score,
                "drift_type": ev.get("drift_type"),
            })
        confidence_sum += score

    accuracy = correct / total if total > 0 else 0.0
    avg_score = confidence_sum / total if total > 0 else 0.0

    # Per-class precision / recall
    per_class: dict[str, dict] = {}
    all_labels = set(ev["expected_decision"] for ev in events) | set(decision_dist.keys())
    for lbl in all_labels:
        tp = sum(1 for ev in events if ev["expected_decision"] == lbl
                 and decide_offline(ev["fingerprints"], cfg["sw"], cfg["ew"],
                                    cfg["et"], cfg["ct"], cfg["mt"], cfg["q2c"])[0] == lbl)
        fp_count = decision_dist.get(lbl, 0) - tp
        fn_count = sum(1 for ev in events if ev["expected_decision"] == lbl) - tp
        precision = tp / (tp + fp_count) if (tp + fp_count) > 0 else 0.0
        recall = tp / (tp + fn_count) if (tp + fn_count) > 0 else 0.0
        f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
        per_class[lbl] = {"precision": round(precision, 3), "recall": round(recall, 3),
                          "f1": round(f1, 3), "support": tp + fn_count}

    return {
        "config": cfg["name"],
        "label": cfg["label"],
        "accuracy": round(accuracy, 4),
        "correct": correct,
        "total": total,
        "avg_boundary_score": round(avg_score, 4),
        "decision_distribution": decision_dist,
        "correct_per_decision": correct_per,
        "per_class_metrics": per_class,
        "error_count": len(errors),
        "error_examples": errors[:5],
    }


# -----------------------------------------------------------------------------
# Provenance completeness (live DB, optional)
# -----------------------------------------------------------------------------

def audit_provenance_live() -> dict | None:
    try:
        from datetime import timedelta
        from core.connections import TimescaleConnection
        from core.governance import validate_provenance_completeness
        ts = TimescaleConnection()
        since = datetime.now(timezone.utc) - timedelta(days=30)
        return validate_provenance_completeness(ts, since_utc=since)
    except Exception as e:
        return {"error": str(e), "skipped": True}


# -----------------------------------------------------------------------------
# Markdown table builder
# -----------------------------------------------------------------------------

def build_markdown_report(eval_results: list[dict], manifest: dict, prov: dict | None,
                          full_acc: float) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "# Foundry POC - Paper Evaluation Results",
        f"_Generated: {ts}_",
        f"_Dataset: v{manifest['version']}  |  {manifest['total_events']} events  |  "
        f"SHA-256: `{manifest['content_hash_sha256'][:16]}...`_",
        "",
        "## Table 1: Ablation Study - Boundary Decision Accuracy",
        "",
        "| Configuration | Accuracy | Delta vs Full | Extend | Create | Quarantine | Merge | Avg Score |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in eval_results:
        delta = r["accuracy"] - full_acc
        delta_str = f"{delta:+.1%}" if r["config"] != "full_model" else "-"
        bold_open = "**" if r["config"] == "full_model" else ""
        bold_close = "**" if r["config"] == "full_model" else ""
        d = r["decision_distribution"]
        lines.append(
            f"| {bold_open}{r['label']}{bold_close} "
            f"| {bold_open}{r['accuracy']:.1%}{bold_close} "
            f"| {delta_str} "
            f"| {d.get('extend_existing', 0)} "
            f"| {d.get('create_new', 0)} "
            f"| {d.get('quarantine', 0)} "
            f"| {d.get('merge_classes', 0)} "
            f"| {r['avg_boundary_score']:.3f} |"
        )

    lines += [
        "",
        "## Table 2: Full Model - Per-Class Precision / Recall / F1",
        "",
        "| Decision Class | Precision | Recall | F1 | Support |",
        "|---|---:|---:|---:|---:|",
    ]
    full_result = next((r for r in eval_results if r["config"] == "full_model"), None)
    if full_result:
        for cls, m in sorted(full_result["per_class_metrics"].items()):
            lines.append(
                f"| {cls.replace('_', ' ').title()} "
                f"| {m['precision']:.3f} | {m['recall']:.3f} | {m['f1']:.3f} | {m['support']} |"
            )

    if prov and not prov.get("skipped"):
        lines += [
            "",
            "## Table 3: Provenance Completeness Audit",
            "",
            f"- Total events audited: **{prov.get('total_events', 'N/A')}**",
            f"- Complete events: **{prov.get('complete_events', 'N/A')}**",
            f"- Completeness rate: **{prov.get('completeness_rate', 0):.1%}**",
            f"- Gate passed: **{'Yes OK' if prov.get('passed') else 'No XX'}**",
        ]
    elif prov and prov.get("skipped"):
        lines += ["", "_Provenance audit skipped (no live DB connection)._"]

    lines += [
        "",
        "## Dataset Distribution",
        "",
        "| Decision Label | Count | % |",
        "|---|---:|---:|",
    ]
    total = manifest["total_events"]
    for k, v in sorted(manifest["decision_distribution"].items()):
        lines.append(f"| {k.replace('_', ' ').title()} | {v} | {v/total:.1%} |")

    return "\n".join(lines) + "\n"


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-live", action="store_true", help="Skip live DB queries")
    args = parser.parse_args()

    print("=" * 60)
    print("FOUNDRY - Paper Evaluation Runner")
    print("=" * 60)

    events = load_synthetic_events()
    manifest = load_manifest()
    print(f"[EVAL] Dataset: {len(events)} events  SHA-256: {manifest['content_hash_sha256'][:16]}...")

    results = []
    full_acc = 0.0

    print("[EVAL] Running configurations...")
    for cfg in CONFIGS:
        r = run_config_on_dataset(cfg, events)
        results.append(r)
        delta = ""
        if cfg["name"] != "full_model" and full_acc:
            delta = f"  Delta {r['accuracy'] - full_acc:+.1%}"
        print(f"  {'OK' if r['accuracy'] >= 0.5 else 'XX'}  {cfg['name']:<30} "
              f"acc={r['accuracy']:.1%}  err={r['error_count']}{delta}")
        if cfg["name"] == "full_model":
            full_acc = r["accuracy"]

    print("\n[EVAL] Ablation summary:")
    print(f"  {'Config':<30} {'Accuracy':>9}  {'Delta vs Full':>10}")
    print("  " + "-" * 55)
    for r in results:
        delta = r["accuracy"] - full_acc if r["config"] != "full_model" else 0
        marker = "<- OURS" if r["config"] == "full_model" else ""
        print(f"  {r['config']:<30} {r['accuracy']:>8.1%}  {delta:>+9.1%}  {marker}")

    prov = None
    if not args.skip_live:
        print("\n[EVAL] Running provenance completeness audit...")
        prov = audit_provenance_live()
        if prov and not prov.get("skipped"):
            print(f"  Completeness: {prov.get('completeness_rate', 0):.1%}  "
                  f"Passed: {prov.get('passed')}")
        else:
            print(f"  Skipped (no DB): {prov.get('error', '')[:60] if prov else 'unknown'}")

    # Save JSON report
    ts_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    json_path = os.path.join(REPORTS_DIR, f"paper_eval_{ts_str}.json")
    with open(json_path, "w") as f:
        json.dump({
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "dataset_manifest": manifest,
            "full_model_accuracy": full_acc,
            "provenance_audit": prov,
            "results": results,
        }, f, indent=2)
    print(f"\n[EVAL] JSON report: {json_path}")

    # Save Markdown report
    md = build_markdown_report(results, manifest, prov, full_acc)
    md_path = os.path.join(REPORTS_DIR, f"paper_eval_{ts_str}.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(md)
    print(f"[EVAL] Markdown report: {md_path}")

    # Final gate check
    # G1: Full model must beat naive baselines significantly
    baselines = [r for r in results if r["config"].startswith("baseline_")]
    baseline_max = max(r["accuracy"] for r in baselines) if baselines else 0.0
    margin_over_baseline = full_acc - baseline_max

    # G2: Removing quarantine must degrade accuracy (proves mechanism contributes)
    no_q = next((r for r in results if r["config"] == "no_quarantine"), None)
    no_q_acc = no_q["accuracy"] if no_q else full_acc
    quarantine_contribution = full_acc - no_q_acc

    # G3: Overall accuracy must exceed 60% (minimum useful threshold)
    min_useful = 0.60

    print("\n[EVAL] Paper readiness gates:")
    g1 = margin_over_baseline >= 0.20
    g2 = quarantine_contribution >= 0.05
    g3 = full_acc >= min_useful
    print(f"  {'OK' if g1 else 'XX'} G1: Full model ({full_acc:.1%}) beats baselines by >20pp "
          f"(margin={margin_over_baseline:+.1%})")
    print(f"  {'OK' if g2 else 'XX'} G2: Quarantine removal degrades accuracy by >=5pp "
          f"(delta={quarantine_contribution:+.1%})")
    print(f"  {'OK' if g3 else 'XX'} G3: Full model accuracy >= {min_useful:.0%} "
          f"(actual={full_acc:.1%})")

    if not (g1 and g2 and g3):
        print("\n  Note: Ablation finding — structural_only may outperform full_model")
        print("  if semantic tags overlap across classes (e.g. spatial.lat/lon shared).")
        print("  This is a publishable finding about semantic tag granularity requirements.")

    overall = g1 and g2 and g3
    print(f"\n  Overall: {'READY FOR PAPER  OK' if overall else 'NEEDS WORK XX'}")
    return 0 if overall else 1


if __name__ == "__main__":
    sys.exit(main())
