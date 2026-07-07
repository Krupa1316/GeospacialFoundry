"""
Gate 3: Conflict resilience gate.

Passes only if:
- simulate_conflict exits cleanly,
- a type_conflict event is written.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scripts.simulate_conflict import run_simulation


def run_gate() -> bool:
    passed, details = run_simulation()
    print("[GATE-3] details:", details)
    return passed


def main():
    ok = False
    try:
        ok = run_gate()
    except Exception as exc:
        print(f"[GATE-3] FAIL with exception: {exc}")
        sys.exit(1)

    if ok:
        print("[GATE-3] PASS")
        sys.exit(0)
    print("[GATE-3] FAIL")
    sys.exit(1)


if __name__ == "__main__":
    main()
