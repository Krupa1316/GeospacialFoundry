#!/usr/bin/env python
"""
foundry/scripts/run_all_experiments.py
One-command experiment runner for full paper reproducibility.

Runs in sequence:
  1. Synthetic dataset generation
  2. Paper evaluation (offline ablation + baselines)
  3. System metrics (offline)
  4. End-to-end demo
  5. Live evaluation (if --live flag and DB reachable)

All outputs saved to reports/. Exit code 0 = all paper gates pass.

Usage:
    cd foundry
    python scripts/run_all_experiments.py            # offline only
    python scripts/run_all_experiments.py --live     # include live DB checks
    python scripts/run_all_experiments.py --fast     # skip demo (CI mode)
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import datetime, timezone

SCRIPTS = os.path.dirname(__file__)
ROOT = os.path.join(SCRIPTS, "..")


def _run(label: str, args: list[str], required: bool = True) -> int:
    env = os.environ.copy()
    env.setdefault("PYTHONIOENCODING", "utf-8")
    print(f"\n{'='*60}")
    print(f"  {label}")
    print(f"{'='*60}")
    result = subprocess.run(
        [sys.executable] + args,
        cwd=ROOT,
        env=env,
    )
    if result.returncode != 0 and required:
        print(f"\n  [FAIL] {label} exited with code {result.returncode}")
    return result.returncode


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true",
                        help="Include live DB provenance audit in paper eval")
    parser.add_argument("--fast", action="store_true",
                        help="Skip interactive demo (faster, suitable for CI)")
    args = parser.parse_args()

    start = datetime.now(timezone.utc)
    print("\n" + "=" * 60)
    print("  FOUNDRY - Full Paper Experiment Suite")
    print(f"  Started: {start.strftime('%Y-%m-%d %H:%M UTC')}")
    print("=" * 60)

    results: dict[str, int] = {}

    # Step 1: Generate frozen synthetic dataset
    results["dataset"] = _run(
        "Step 1/4 - Generate synthetic dataset",
        ["scripts/generate_synthetic_dataset.py"],
    )

    # Step 2: Paper evaluation (ablation + baselines + gates)
    eval_args = ["scripts/run_paper_eval.py"]
    if not args.live:
        eval_args.append("--skip-live")
    results["paper_eval"] = _run(
        "Step 2/4 - Paper evaluation (ablation + baselines)",
        eval_args,
        required=True,
    )

    # Step 3: System metrics
    results["metrics"] = _run(
        "Step 3/4 - System metrics computation",
        ["scripts/compute_metrics.py", "--offline"],
    )

    # Step 4: End-to-end demo
    if not args.fast:
        results["demo"] = _run(
            "Step 4/4 - End-to-end governance loop demo",
            ["scripts/demo_e2e.py"],
        )
    else:
        results["demo"] = 0
        print("\n  [SKIP] Demo skipped (--fast mode)")

    # Summary
    elapsed = (datetime.now(timezone.utc) - start).total_seconds()
    print(f"\n{'='*60}")
    print(f"  FOUNDRY - Experiment Suite Complete  ({elapsed:.1f}s)")
    print(f"{'='*60}")

    all_pass = True
    for step, code in results.items():
        status = "  OK" if code == 0 else "  FAIL"
        print(f"  {status}  {step}")
        if code != 0:
            all_pass = False

    reports_dir = os.path.join(ROOT, "reports")
    report_files = sorted(
        [f for f in os.listdir(reports_dir) if f.endswith(".md")],
        reverse=True,
    )[:6]
    print(f"\n  Reports saved to: reports/")
    for f in report_files:
        print(f"    - {f}")

    print(f"\n  Result: {'ALL EXPERIMENTS PASSED - PAPER READY' if all_pass else 'SOME STEPS FAILED - SEE ABOVE'}")
    return 0 if all_pass else 1


if __name__ == "__main__":
    sys.exit(main())
