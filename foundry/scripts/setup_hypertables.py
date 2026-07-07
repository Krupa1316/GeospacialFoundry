"""
foundry/scripts/setup_hypertables.py
One-time setup: creates PostGIS extension + positions hypertable + spatial indexes.

Usage:
    cd foundry
    python scripts/setup_hypertables.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import TimescaleConnection
from core.timeseries import ensure_hypertables, domain_stats


def main():
    print("[FOUNDRY] Setting up TimescaleDB hypertables...")
    ts = TimescaleConnection()

    if not ts.test_connection():
        print("[FOUNDRY] TimescaleDB is not reachable. Run: docker compose up -d timescaledb")
        sys.exit(1)

    ensure_hypertables(ts)
    print("[FOUNDRY] PostGIS extension          ✓")
    print("[FOUNDRY] positions hypertable       ✓")
    print("[FOUNDRY] Spatial + temporal indexes  ✓")

    # Verify
    rows = ts.fetch("""
        SELECT hypertable_name
        FROM timescaledb_information.hypertables
        WHERE hypertable_name = 'positions'
    """)
    if rows:
        print(f"[FOUNDRY] Hypertable confirmed: {rows[0]['hypertable_name']}")
    else:
        print("[FOUNDRY] WARNING: hypertable not found after creation!")
        sys.exit(1)

    stats = domain_stats(ts)
    if stats:
        print(f"[FOUNDRY] Existing data: {len(stats)} domains")
        for s in stats:
            print(f"  {s['domain']}: {s['record_count']} records, {s['entity_count']} entities")
    else:
        print("[FOUNDRY] No position data yet (empty hypertable — ready for ingestion)")

    print("[FOUNDRY] Stage 7 setup complete.")


if __name__ == "__main__":
    main()
