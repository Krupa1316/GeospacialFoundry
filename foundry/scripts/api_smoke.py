"""
foundry/scripts/api_smoke.py
Stage 8 API smoke checks.

Validates:
- FastAPI app import works
- Core router endpoints return successful responses

Usage:
    cd foundry
    python scripts/api_smoke.py
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from fastapi.testclient import TestClient

from api.main import app


def main() -> int:
    print("[API-SMOKE] Importing FastAPI app...")
    client = TestClient(app)

    checks = [
        ("GET /", "/", 200),
        ("GET /api/v1/system/health", "/api/v1/system/health", 200),
        ("GET /api/v1/ontology/classes", "/api/v1/ontology/classes", 200),
        ("GET /api/v1/geo/stats", "/api/v1/geo/stats", 200),
    ]

    all_ok = True
    for label, path, expected in checks:
        response = client.get(path)
        ok = response.status_code == expected
        print(f"[API-SMOKE] {label:<35} {'PASS' if ok else 'FAIL'} ({response.status_code})")
        if not ok:
            all_ok = False

    if all_ok:
        print("[API-SMOKE] Stage 8 API smoke checks passed.")
        return 0

    print("[API-SMOKE] Stage 8 API smoke checks failed.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
