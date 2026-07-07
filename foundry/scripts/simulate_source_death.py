from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from uuid import UUID

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import TimescaleConnection
from monitors.source_monitor import check_all_connectors, ensure_connector_record


def run_simulation() -> tuple[bool, dict]:
    ts = TimescaleConnection()
    ts.ensure_schema()

    connector_id = ensure_connector_record(
        name="OpenSky",
        endpoint="https://opensky-network.org/api/states/all",
        classes_fed=["Aircraft", "MovingObject"],
        stale_threshold_mins=30,
    )

    print("[SIMULATE] Patching OpenSky last_pull to 60 minutes ago...")
    stale_dt = datetime.now(timezone.utc) - timedelta(minutes=60)
    ts.execute(
        """
        UPDATE connector_records
        SET last_successful_pull = %s,
            stale_threshold_mins = %s,
            status = %s
        WHERE connector_id = %s
        """,
        (stale_dt, 30, "alive", connector_id),
    )

    dead = check_all_connectors()
    dead_ids = {str(row["connector_id"]) for row in dead}
    dead_ok = connector_id in dead_ids

    event_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE event_type = %s AND severity = %s
        """,
        ("source_died", "critical"),
    )
    event_ok = int(event_rows[0]["count"]) > 0

    print("[SIMULATE] Restoring OpenSky connector...")
    ts.execute(
        """
        UPDATE connector_records
        SET last_successful_pull = %s
        WHERE connector_id = %s
        """,
        (datetime.now(timezone.utc), connector_id),
    )
    _ = check_all_connectors()

    status_rows = ts.fetch(
        "SELECT status FROM connector_records WHERE connector_id = %s LIMIT 1",
        (connector_id,),
    )
    recovered_ok = bool(status_rows and status_rows[0]["status"] == "alive")

    return dead_ok and event_ok and recovered_ok, {
        "dead_detected": dead_ok,
        "source_died_event": event_ok,
        "recovered": recovered_ok,
    }


def main():
    try:
        ok, details = run_simulation()
        print("[SIMULATE-SOURCE-DEATH] details:", details)
        sys.exit(0 if ok else 1)
    except Exception as exc:
        print(f"[SIMULATE-SOURCE-DEATH] FAIL with exception: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
