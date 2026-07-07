"""
Stage 2 simulation: rescue-path handling.

Pass criteria:
- Script exits cleanly (no crash).
- Rescue artifacts are written to MinIO for non-confident fields (e.g. squawk).
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.pipeline import Stage2Pipeline


def run_simulation() -> tuple[bool, dict]:
    pipeline = Stage2Pipeline()
    record = {
        "icao24": "res123",
        "callsign": "RESCUE01",
        "latitude": 40.0,
        "longitude": -73.9,
        "squawk": "7500",
        "mystery_field": "ZX-77",
    }
    summary = pipeline.process_record(record, class_name="Aircraft", source_name="simulate_rescue")
    rescue_objects = summary.get("rescue_objects", [])

    passed = summary.get("rescued", 0) > 0 and any("squawk" in name for name in rescue_objects)
    details = {
        "rescued": summary.get("rescued", 0),
        "rescue_objects": rescue_objects,
        "summary": summary,
    }
    return passed, details


def main():
    try:
        passed, details = run_simulation()
        print("[SIM-RESCUE] summary:", details["summary"])
        if passed:
            print("[SIM-RESCUE] PASS")
            sys.exit(0)
        print("[SIM-RESCUE] FAIL")
        sys.exit(1)
    except Exception as exc:
        print(f"[SIM-RESCUE] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
