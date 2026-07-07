"""
Stage 2 simulation: type conflict handling.

Pass criteria:
- Script exits cleanly (no crash).
- A type_conflict event row is written to PostgreSQL.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import TimescaleConnection
from core.enums import ChangeEventType
from core.pipeline import Stage2Pipeline


def run_simulation() -> tuple[bool, dict]:
    pipeline = Stage2Pipeline()
    ts = TimescaleConnection()
    ts.ensure_schema()

    before_rows = ts.fetch(
        "SELECT COUNT(*) AS count FROM ontology_change_events WHERE event_type = %s",
        (ChangeEventType.TYPE_CONFLICT.value,),
    )
    before_count = int(before_rows[0]["count"])

    baseline_record = {
        "icao24": "abc123",
        "callsign": "SIM100",
        "altitude": 36000.0,
        "velocity": 240.2,
        "latitude": 42.1,
        "longitude": -71.0,
        "on_ground": False,
    }
    conflict_record = {
        "icao24": "abc123",
        "callsign": "SIM100",
        "altitude": "FL390",
        "velocity": 241.8,
        "latitude": 42.2,
        "longitude": -70.9,
        "on_ground": False,
    }

    pipeline.process_record(baseline_record, class_name="Aircraft", source_name="simulate_conflict")
    summary = pipeline.process_record(conflict_record, class_name="Aircraft", source_name="simulate_conflict")

    after_rows = ts.fetch(
        "SELECT COUNT(*) AS count FROM ontology_change_events WHERE event_type = %s",
        (ChangeEventType.TYPE_CONFLICT.value,),
    )
    after_count = int(after_rows[0]["count"])

    passed = summary["conflicts"] > 0 and after_count > before_count
    details = {
        "before_count": before_count,
        "after_count": after_count,
        "summary": summary,
    }
    return passed, details


def main():
    try:
        passed, details = run_simulation()
        print("[SIM-CONFLICT] summary:", details["summary"])
        print(
            f"[SIM-CONFLICT] type_conflict rows before={details['before_count']} after={details['after_count']}"
        )
        if passed:
            print("[SIM-CONFLICT] PASS")
            sys.exit(0)
        print("[SIM-CONFLICT] FAIL")
        sys.exit(1)
    except Exception as exc:
        print(f"[SIM-CONFLICT] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
