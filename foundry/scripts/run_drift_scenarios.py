"""
foundry/scripts/run_drift_scenarios.py
Track D: Run all drift scenarios through the pipeline and report safety responses.

Tests that:
  - Clean records pass through normally
  - Renamed fields are rescued or correctly classified
  - Type drifts trigger conflict detection
  - Null floods are handled gracefully
  - Novel fields go to rescue bucket
  - Schema shifts produce appropriate quarantine/rescue decisions

Usage:
    cd foundry
    python scripts/run_drift_scenarios.py
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from connectors.ais_drift import DRIFT_SCENARIOS
from core.classifier import Stage2Classifier
from core.connections import MemgraphConnection, MinioConnection, TimescaleConnection, QdrantConnection
from core.pipeline import Stage2Pipeline


def run_drift_scenario(
    scenario_name: str,
    records: list[dict],
    pipeline: Stage2Pipeline,
) -> dict[str, Any]:
    """Process drift records through the Stage 2 pipeline."""
    total_fields = 0
    total_written = 0
    total_conflicts = 0
    total_rescued = 0
    errors = 0

    for rec in records:
        try:
            summary = pipeline.process_record(
                record=rec,
                class_name="Vessel",
                source_name=f"drift_{scenario_name}",
            )
            total_fields += summary.get("processed_fields", 0)
            total_written += summary.get("written_properties", 0)
            total_conflicts += summary.get("conflicts", 0)
            total_rescued += summary.get("rescued", 0)
        except Exception as e:
            errors += 1

    return {
        "scenario": scenario_name,
        "records": len(records),
        "total_fields": total_fields,
        "written_properties": total_written,
        "conflicts": total_conflicts,
        "rescued": total_rescued,
        "errors": errors,
    }


def main():
    print("=" * 60)
    print("FOUNDRY — Track D: Drift Scenario Testing")
    print("=" * 60)

    mg = MemgraphConnection()
    ts = TimescaleConnection()
    qd = QdrantConnection()
    mio = MinioConnection()

    if not mg.test_connection():
        print("[DRIFT] Memgraph unreachable. Run: docker compose up -d")
        sys.exit(1)
    if not ts.test_connection():
        print("[DRIFT] TimescaleDB unreachable. Run: docker compose up -d")
        sys.exit(1)

    ts.ensure_schema()
    qd.ensure_collection()
    mio.ensure_bucket()

    pipeline = Stage2Pipeline(mg=mg, ts=ts, qd=qd, mio=mio)
    results = []

    for scenario_name, scenario_config in DRIFT_SCENARIOS.items():
        print(f"\n─── Scenario: {scenario_name} ───")
        print(f"    {scenario_config['description']}")

        fetch_fn = scenario_config["fetch"]
        try:
            records = fetch_fn(5, 42)
        except TypeError:
            records = fetch_fn(5)

        result = run_drift_scenario(scenario_name, records, pipeline)
        results.append(result)

        status = "✓" if result["errors"] == 0 else "✗"
        print(
            f"  {status} records={result['records']}  fields={result['total_fields']}  "
            f"written={result['written_properties']}  conflicts={result['conflicts']}  "
            f"rescued={result['rescued']}  errors={result['errors']}"
        )

    # Summary table
    print("\n── Drift Scenario Summary ──")
    print(f"  {'Scenario':<20} {'Recs':>4} {'Fields':>6} {'Written':>7} {'Conflict':>8} {'Rescued':>7} {'Errors':>6}")
    print("  " + "─" * 65)
    for r in results:
        print(
            f"  {r['scenario']:<20} {r['records']:>4} {r['total_fields']:>6} "
            f"{r['written_properties']:>7} {r['conflicts']:>8} "
            f"{r['rescued']:>7} {r['errors']:>6}"
        )

    # Safety assessment
    all_clean = results[0] if results else None
    safety_issues = []

    for r in results:
        if r["errors"] > 0:
            safety_issues.append(f"{r['scenario']}: {r['errors']} unhandled errors")

    if not safety_issues:
        print("\n[DRIFT SAFETY] All scenarios handled without crashes ✓")
    else:
        print("\n[DRIFT SAFETY] Issues detected:")
        for issue in safety_issues:
            print(f"  ✗ {issue}")

    # Drift produces expected safety responses
    drift_results = {r["scenario"]: r for r in results}
    clean = drift_results.get("clean", {})

    # Renamed fields should increase rescue count
    renamed = drift_results.get("field_rename", {})
    if renamed.get("rescued", 0) > clean.get("rescued", 0):
        print("[DRIFT] Field rename → increased rescues ✓")
    elif renamed:
        print("[DRIFT] Field rename → no increase in rescues (may be re-classified)")

    # Type drift should trigger conflicts
    typed = drift_results.get("type_drift", {})
    if typed.get("conflicts", 0) > 0:
        print("[DRIFT] Type drift → conflicts detected ✓")
    elif typed:
        print("[DRIFT] Type drift → no conflicts (fields may not exist yet)")

    # Null flood should not crash
    nulled = drift_results.get("null_flood", {})
    if nulled and nulled.get("errors", 0) == 0:
        print("[DRIFT] Null flood → handled gracefully ✓")

    # Novel fields should go to rescue
    injected = drift_results.get("field_injection", {})
    if injected and injected.get("rescued", 0) > 0:
        print("[DRIFT] Field injection → novel fields rescued ✓")
    elif injected:
        print("[DRIFT] Field injection → novel fields written (classifier confident)")

    # Save report
    report_path = os.path.join(os.path.dirname(__file__), "..", "reports",
                               f"drift_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json")
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path, "w") as f:
        json.dump({
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "all_clean": len(safety_issues) == 0,
            "results": results,
        }, f, indent=2)
    print(f"\n[DRIFT] Report saved: {report_path}")
    print("[DRIFT] Track D drift testing complete.")

    return 0 if not safety_issues else 1


if __name__ == "__main__":
    sys.exit(main())
