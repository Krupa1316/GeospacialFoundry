"""
Stage 0 — Health Check
Verifies all 5 storage services in the ontology Docker stack are reachable.

Usage:
    python scripts/health_check.py

Expected output (all services healthy):
    [OK] Memgraph        bolt://localhost:7687   — ONLINE
    [OK] TimescaleDB     localhost:5432          — ONLINE
    [OK] Qdrant          http://localhost:6333   — ONLINE
    [OK] Redis           localhost:6379          — ONLINE
    [OK] MinIO           http://localhost:9000   — ONLINE

    All 5 services healthy. Stage 0 complete.
"""

import sys
import time
import urllib.request
import urllib.error

# ── rich is optional; fall back to plain print if not installed ───────────────
try:
    from rich.console import Console
    from rich.table import Table
    from rich import box
    _rich = True
    console = Console()
except ImportError:
    _rich = False


# ─────────────────────────────────────────────────────────────────────────────
# Individual service checks
# ─────────────────────────────────────────────────────────────────────────────

def check_memgraph(host: str = "localhost", port: int = 7687) -> tuple[bool, str]:
    """Attempt a TCP connection on the Bolt port."""
    import socket
    try:
        with socket.create_connection((host, port), timeout=3):
            return True, "ONLINE"
    except (ConnectionRefusedError, socket.timeout, OSError) as e:
        return False, str(e)


def check_timescaledb(host: str = "localhost", port: int = 5432,
                      user: str = "ontology", password: str = "ontology",
                      dbname: str = "ontology") -> tuple[bool, str]:
    try:
        import psycopg2  # noqa: PLC0415
        conn = psycopg2.connect(
            host=host, port=port, user=user, password=password,
            dbname=dbname, connect_timeout=3
        )
        conn.close()
        return True, "ONLINE"
    except ImportError:
        # psycopg2 not installed yet — fall back to TCP
        import socket
        try:
            with socket.create_connection((host, port), timeout=3):
                return True, "ONLINE (TCP only — psycopg2 not installed)"
        except Exception as e:
            return False, str(e)
    except Exception as e:
        return False, str(e)


def check_qdrant(base_url: str = "http://localhost:6333") -> tuple[bool, str]:
    try:
        req = urllib.request.Request(f"{base_url}/readyz", method="GET")
        with urllib.request.urlopen(req, timeout=3) as resp:
            if resp.status == 200:
                return True, "ONLINE"
            return False, f"HTTP {resp.status}"
    except urllib.error.URLError as e:
        return False, str(e.reason)
    except Exception as e:
        return False, str(e)


def check_redis(host: str = "localhost", port: int = 6379) -> tuple[bool, str]:
    try:
        import redis as redis_lib  # noqa: PLC0415
        r = redis_lib.Redis(host=host, port=port, socket_connect_timeout=3)
        pong = r.ping()
        return (True, "ONLINE") if pong else (False, "No PONG")
    except ImportError:
        import socket
        try:
            with socket.create_connection((host, port), timeout=3):
                return True, "ONLINE (TCP only — redis-py not installed)"
        except Exception as e:
            return False, str(e)
    except Exception as e:
        return False, str(e)


def check_minio(base_url: str = "http://localhost:9000") -> tuple[bool, str]:
    try:
        req = urllib.request.Request(
            f"{base_url}/minio/health/live", method="GET"
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            if resp.status == 200:
                return True, "ONLINE"
            return False, f"HTTP {resp.status}"
    except urllib.error.URLError as e:
        return False, str(e.reason)
    except Exception as e:
        return False, str(e)


# ─────────────────────────────────────────────────────────────────────────────
# Runner
# ─────────────────────────────────────────────────────────────────────────────

SERVICES = [
    ("Memgraph",    "bolt://localhost:7687",  check_memgraph),
    ("TimescaleDB", "localhost:5432",         check_timescaledb),
    ("Qdrant",      "http://localhost:6333",  check_qdrant),
    ("Redis",       "localhost:6379",         check_redis),
    ("MinIO",       "http://localhost:9000",  check_minio),
]


def run_checks(retries: int = 1, retry_delay: float = 2.0) -> bool:
    results = []

    for name, address, check_fn in SERVICES:
        ok, msg = False, "unknown"
        for attempt in range(retries):
            ok, msg = check_fn()
            if ok:
                break
            if attempt < retries - 1:
                time.sleep(retry_delay)
        results.append((name, address, ok, msg))

    # ── Print results ─────────────────────────────────────────────────────────
    if _rich:
        table = Table(box=box.ROUNDED, show_header=True, header_style="bold cyan")
        table.add_column("Status",  width=6)
        table.add_column("Service", width=14)
        table.add_column("Address", width=28)
        table.add_column("Result")

        for name, address, ok, msg in results:
            status = "[bold green]OK[/]" if ok else "[bold red]FAIL[/]"
            result = f"[green]{msg}[/]" if ok else f"[red]{msg}[/]"
            table.add_row(status, name, address, result)

        console.print()
        console.print(table)
    else:
        print()
        for name, address, ok, msg in results:
            tag = "OK  " if ok else "FAIL"
            print(f"[{tag}] {name:<14}  {address:<28}  — {msg}")

    all_ok = all(r[2] for r in results)
    count_ok = sum(r[2] for r in results)

    print()
    if all_ok:
        msg = f"All {len(SERVICES)} services healthy. Stage 0 complete. ✓"
        if _rich:
            console.print(f"[bold green]{msg}[/]")
        else:
            print(msg)
    else:
        msg = (
            f"{count_ok}/{len(SERVICES)} services online. "
            "Make sure Docker Compose is running:  docker compose up -d"
        )
        if _rich:
            console.print(f"[bold red]{msg}[/]")
        else:
            print(msg)
    print()

    return all_ok


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ontology stack health check")
    parser.add_argument(
        "--retries", type=int, default=1,
        help="Number of retry attempts per service (default: 1)"
    )
    parser.add_argument(
        "--wait", action="store_true",
        help="Keep retrying until all services are up (useful after docker compose up)"
    )
    args = parser.parse_args()

    if args.wait:
        print("Waiting for all services to become healthy...")
        while True:
            if run_checks(retries=1):
                break
            print("Retrying in 5 s...")
            time.sleep(5)
    else:
        ok = run_checks(retries=args.retries)
        sys.exit(0 if ok else 1)
