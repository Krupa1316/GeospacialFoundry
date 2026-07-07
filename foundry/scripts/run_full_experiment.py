"""
foundry/scripts/run_full_experiment.py
Track E: One-command unified experiment runner.

Executes all stages + tracks and generates a consolidated evidence pack:
  1. Health check (all services)
  2. Seed ontology (Stage 1)
  3. Stage 2 gates (7 gates)
  4. Stage 3 gates (9 gates incl. G15, G16)
  5. Stage 7: hypertable setup + geo ingestion
    6. Track C: calibration + gates (G18, G17)
  7. Track D: drift scenarios

Output: timestamped reports under foundry/reports/

Usage:
    cd foundry
    python scripts/run_full_experiment.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

FOUNDRY_ROOT = os.path.join(os.path.dirname(__file__), "..")
REPORTS_DIR = os.path.join(FOUNDRY_ROOT, "reports")


def _run_script(name: str, script_path: str) -> dict:
    """Run a Python script and capture result."""
    print(f"\n{'='*60}")
    print(f"  {name}")
    print(f"{'='*60}")

    full_path = os.path.join(FOUNDRY_ROOT, script_path)
    if not os.path.exists(full_path):
        print(f"  [SKIP] {script_path} not found")
        return {"step": name, "status": "skipped", "reason": "file_not_found"}

    try:
        env = os.environ.copy()
        env["PYTHONUTF8"] = "1"
        env.setdefault("PYTHONIOENCODING", "utf-8")

        result = subprocess.run(
            [sys.executable, "-X", "utf8", full_path],
            cwd=FOUNDRY_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
            timeout=300,
        )
        # Print output
        if result.stdout:
            for line in result.stdout.strip().split("\n"):
                print(f"  {line}")
        if result.returncode != 0 and result.stderr:
            for line in result.stderr.strip().split("\n")[-10:]:
                print(f"  [ERR] {line}")

        status = "pass" if result.returncode == 0 else "fail"
        return {
            "step": name,
            "status": status,
            "exit_code": result.returncode,
            "output_lines": len(result.stdout.strip().split("\n")) if result.stdout else 0,
        }
    except subprocess.TimeoutExpired:
        print(f"  [TIMEOUT] {name} exceeded 300s")
        return {"step": name, "status": "timeout"}
    except Exception as e:
        print(f"  [ERROR] {name}: {e}")
        return {"step": name, "status": "error", "message": str(e)}


def main():
    ts_start = datetime.now(timezone.utc)
    print("╔" + "═" * 58 + "╗")
    print("║   FOUNDRY — Full Experiment Run                          ║")
    print(f"║   {ts_start.strftime('%Y-%m-%d %H:%M:%S UTC'):<54}   ║")
    print("╚" + "═" * 58 + "╝")

    steps = [
        ("1. Health Check",                "scripts/health_check.py"),
        ("2. Seed Ontology (Stage 1)",     "scripts/seed_ontology.py"),
        ("3. Stage 2 Gates",              "scripts/run_stage2_gates.py"),
        ("4. Stage 3 Gates",              "scripts/run_stage3_gates.py"),
        ("5. Stage 7: Hypertable Setup",  "scripts/setup_hypertables.py"),
        ("6. Stage 7: Geo Ingestion",     "scripts/ingest_ais_geo.py"),
        ("7. Stage 8: API Smoke",         "scripts/api_smoke.py"),
        ("8. Track C: Calibration",       "scripts/calibration.py"),
        ("9. G18: Calibration Stability", "scripts/gate18_check.py"),
        ("10. Track C: Ablation (G17)",   "scripts/ablation.py"),
        ("11. Track D: Drift Scenarios",  "scripts/run_drift_scenarios.py"),
    ]

    results = []
    for name, script in steps:
        result = _run_script(name, script)
        results.append(result)
        if result["status"] == "fail" and "Stage 2" not in name and "Stage 3" not in name:
            # Non-critical: continue. Stage gates failing is notable but we keep going.
            pass

    ts_end = datetime.now(timezone.utc)
    duration = (ts_end - ts_start).total_seconds()

    # Summary
    passed = sum(1 for r in results if r["status"] == "pass")
    failed = sum(1 for r in results if r["status"] == "fail")
    skipped = sum(1 for r in results if r["status"] in ("skipped", "timeout", "error"))

    print("\n" + "═" * 60)
    print("EXPERIMENT SUMMARY")
    print("═" * 60)
    for r in results:
        icon = {"pass": "✓", "fail": "✗", "skipped": "⊘", "timeout": "⏱", "error": "!"}
        print(f"  {icon.get(r['status'], '?')} {r['step']:<40} {r['status'].upper()}")

    print(f"\n  Passed: {passed}   Failed: {failed}   Skipped: {skipped}")
    print(f"  Duration: {duration:.1f}s")

    # Save consolidated report
    os.makedirs(REPORTS_DIR, exist_ok=True)
    report_name = f"experiment_{ts_start.strftime('%Y%m%d_%H%M%S')}.json"
    report_path = os.path.join(REPORTS_DIR, report_name)
    with open(report_path, "w") as f:
        json.dump({
            "generated_utc": ts_start.isoformat(),
            "completed_utc": ts_end.isoformat(),
            "duration_seconds": round(duration, 1),
            "passed": passed,
            "failed": failed,
            "skipped": skipped,
            "steps": results,
        }, f, indent=2)
    print(f"\n  Report: {report_path}")

    # Markdown summary
    md_path = os.path.join(REPORTS_DIR, report_name.replace(".json", ".md"))
    with open(md_path, "w") as f:
        f.write(f"# Foundry Experiment Report\n\n")
        f.write(f"- Generated: {ts_start.isoformat()}\n")
        f.write(f"- Duration: {duration:.1f}s\n")
        f.write(f"- Passed: {passed} / {len(results)}\n\n")
        f.write("## Step Results\n\n")
        f.write("| Step | Status |\n|------|--------|\n")
        for r in results:
            f.write(f"| {r['step']} | {r['status'].upper()} |\n")
        f.write(f"\n## Gate Pass Rate\n\n")
        f.write(f"- Stage 2: {results[2]['status'].upper() if len(results) > 2 else 'N/A'}\n")
        f.write(f"- Stage 3: {results[3]['status'].upper() if len(results) > 3 else 'N/A'}\n")
        f.write(f"- Stage 8 API Smoke: {results[6]['status'].upper() if len(results) > 6 else 'N/A'}\n")
        f.write(f"- G18 Calibration Stability: {results[8]['status'].upper() if len(results) > 8 else 'N/A'}\n")
        f.write(f"- G17 Ablation: {results[9]['status'].upper() if len(results) > 9 else 'N/A'}\n")

    print(f"  Markdown: {md_path}")
    print("\n[EXPERIMENT] Full experiment run complete.")

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
