"""
Gate 4: Rescue-path integrity gate.

Passes only if:
- simulate_rescue exits cleanly,
- rescue object is written to MinIO for squawk/unknown field path.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scripts.simulate_rescue import run_simulation


def run_gate() -> bool:
    passed, details = run_simulation()
    print("[GATE-4] details:", details)
    return passed


def main():
    ok = False
    try:
        ok = run_gate()
    except Exception as exc:
        print(f"[GATE-4] FAIL with exception: {exc}")
        sys.exit(1)

    if ok:
        print("[GATE-4] PASS")
        sys.exit(0)
    print("[GATE-4] FAIL")
    sys.exit(1)


if __name__ == "__main__":
    main()
