"""
foundry/scripts/run_api.py
Launcher script for the Stage 8 FastAPI service.

Usage:
    cd foundry
    python scripts/run_api.py
"""
import os
import sys
import uvicorn

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

if __name__ == "__main__":
    print("[FOUNDRY API] Starting Uvicorn API server...")
    workers = int(os.getenv("LIVE_API_WORKERS", "2") or "2")
    workers = max(1, min(16, workers))

    limit_concurrency = int(os.getenv("LIVE_API_LIMIT_CONCURRENCY", "2000") or "2000")
    limit_concurrency = max(100, min(100000, limit_concurrency))

    backlog = int(os.getenv("LIVE_API_BACKLOG", "4096") or "4096")
    backlog = max(256, min(65535, backlog))

    timeout_keep_alive = int(os.getenv("LIVE_API_KEEPALIVE_SECONDS", "20") or "20")
    timeout_keep_alive = max(5, min(120, timeout_keep_alive))

    uvicorn.run(
        "api.main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        workers=workers,
        log_level="info",
        limit_concurrency=limit_concurrency,
        backlog=backlog,
        timeout_keep_alive=timeout_keep_alive,
    )
