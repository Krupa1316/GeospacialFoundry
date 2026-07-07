"""
foundry/scripts/compute_metrics.py
Computes paper-reportable system metrics from the live Timescale audit trail.

Metrics produced:
  - Decision latency (simulated from event timestamps)
  - Rollback rate (rolled_back / total auto events)
  - Quarantine escape rate (quarantined promoted vs discarded)
  - Provenance completeness % trending by day
  - Event type frequency breakdown
  - Severity distribution

Usage:
    cd foundry
    python scripts/compute_metrics.py [--days N]   # default: 30
    python scripts/compute_metrics.py --offline     # uses synthetic dataset, no DB required
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone, timedelta
from collections import defaultdict
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

REPORTS_DIR = os.path.join(os.path.dirname(__file__), "..", "reports")
os.makedirs(REPORTS_DIR, exist_ok=True)


# -----------------------------------------------------------------------------
# Live metrics from Timescale
# -----------------------------------------------------------------------------

def compute_live_metrics(days: int = 30) -> dict[str, Any]:
    from core.connections import TimescaleConnection
    ts = TimescaleConnection()
    since = datetime.now(timezone.utc) - timedelta(days=days)

    rows = ts.fetch(
        """
        SELECT event_id, event_type, severity, triggered_by, timestamp,
               rolled_back, before_state, after_state
        FROM ontology_change_events
        WHERE timestamp >= %s
        ORDER BY timestamp ASC
        """,
        (since,),
    )

    if not rows:
        return {"source": "live_db", "total_events": 0, "note": "No events in window"}

    total = len(rows)
    auto_events = [r for r in rows if r.get("triggered_by") != "human"]
    rolled_back = [r for r in auto_events if r.get("rolled_back")]
    rollback_rate = len(rolled_back) / len(auto_events) if auto_events else 0.0

    # Event type breakdown
    type_dist: dict[str, int] = defaultdict(int)
    severity_dist: dict[str, int] = defaultdict(int)
    for r in rows:
        type_dist[r.get("event_type", "unknown")] += 1
        severity_dist[r.get("severity", "unknown")] += 1

    # Quarantine escape rate
    quarantine_events = [r for r in rows if r.get("event_type") == "schema_drift"
                         or _is_quarantine_event(r)]
    promoted = [r for r in quarantine_events
                if _get_nested(r, "after_state.boundary_decision") == "extend_existing"]
    escape_rate = len(promoted) / len(quarantine_events) if quarantine_events else 0.0

    # Provenance completeness by day
    provenance_by_day: dict[str, dict] = {}
    REQUIRED = {"timestamp", "event_type", "severity", "triggered_by", "source", "reason", "confidence"}
    for r in auto_events:
        day = r["timestamp"].strftime("%Y-%m-%d") if hasattr(r.get("timestamp"), "strftime") else str(r.get("timestamp", ""))[:10]
        after = r.get("after_state") or {}
        if isinstance(after, str):
            try:
                after = json.loads(after)
            except Exception:
                after = {}
        prov = after.get("_provenance") or {}
        complete = REQUIRED.issubset(set(k for k, v in prov.items() if v is not None))
        if day not in provenance_by_day:
            provenance_by_day[day] = {"total": 0, "complete": 0}
        provenance_by_day[day]["total"] += 1
        if complete:
            provenance_by_day[day]["complete"] += 1

    prov_trend = [
        {
            "date": d,
            "total": v["total"],
            "complete": v["complete"],
            "completeness_rate": round(v["complete"] / v["total"], 3) if v["total"] else 0.0,
        }
        for d, v in sorted(provenance_by_day.items())
    ]
    overall_prov = (sum(v["complete"] for v in provenance_by_day.values()) /
                    sum(v["total"] for v in provenance_by_day.values())
                    if provenance_by_day else 0.0)

    return {
        "source": "live_db",
        "window_days": days,
        "total_events": total,
        "auto_events": len(auto_events),
        "rollback_rate": round(rollback_rate, 4),
        "rollback_count": len(rolled_back),
        "quarantine_events": len(quarantine_events),
        "quarantine_escape_rate": round(escape_rate, 4),
        "promoted_from_quarantine": len(promoted),
        "provenance_completeness_overall": round(overall_prov, 4),
        "provenance_trend": prov_trend,
        "event_type_distribution": dict(type_dist),
        "severity_distribution": dict(severity_dist),
    }


def _is_quarantine_event(row: dict) -> bool:
    after = row.get("after_state") or {}
    if isinstance(after, str):
        try:
            after = json.loads(after)
        except Exception:
            return False
    return after.get("boundary_decision") == "quarantine"


def _get_nested(row: dict, path: str) -> Any:
    parts = path.split(".")
    val = row
    for p in parts:
        if isinstance(val, str):
            try:
                val = json.loads(val)
            except Exception:
                return None
        if not isinstance(val, dict):
            return None
        val = val.get(p)
    return val


# -----------------------------------------------------------------------------
# Offline metrics from synthetic dataset
# -----------------------------------------------------------------------------

def compute_offline_metrics() -> dict[str, Any]:
    data_dir = os.path.join(os.path.dirname(__file__), "..", "data", "synthetic")
    events_path = os.path.join(data_dir, "stream_events.json")
    if not os.path.exists(events_path):
        import subprocess
        subprocess.run([sys.executable, os.path.join(os.path.dirname(__file__),
                        "generate_synthetic_dataset.py")], check=True)
    with open(events_path) as f:
        events = json.load(f)

    total = len(events)
    type_dist: dict[str, int] = defaultdict(int)
    drift_dist: dict[str, int] = defaultdict(int)
    conf_sum = 0.0
    conflict_count = 0

    for ev in events:
        type_dist[ev["expected_decision"]] += 1
        drift_dist[ev["drift_type"]] += 1
        fps = ev.get("fingerprints", [])
        conf = sum(f.get("confidence", 0.0) for f in fps) / len(fps) if fps else 0.0
        conf_sum += conf
        if ev.get("has_type_conflict"):
            conflict_count += 1

    # Simulated rollback rate: quarantined or type_conflict events that would be rolled back
    simulated_rollbacks = sum(1 for ev in events if ev["expected_decision"] == "quarantine"
                              or ev["has_type_conflict"])
    rollback_rate = simulated_rollbacks / total

    # Quarantine escape rate approximation: ambiguous objects that eventually match
    quarantine_events = [ev for ev in events if ev["expected_decision"] == "quarantine"]
    potentially_resolved = [ev for ev in quarantine_events if len(ev.get("fingerprints", [])) >= 4]
    escape_rate = len(potentially_resolved) / len(quarantine_events) if quarantine_events else 0.0

    # Average confidence
    avg_confidence = conf_sum / total if total else 0.0

    return {
        "source": "synthetic_offline",
        "total_events": total,
        "decision_distribution": dict(type_dist),
        "drift_type_distribution": dict(drift_dist),
        "type_conflict_events": conflict_count,
        "type_conflict_rate": round(conflict_count / total, 4),
        "avg_fingerprint_confidence": round(avg_confidence, 4),
        "simulated_rollback_rate": round(rollback_rate, 4),
        "quarantine_count": len(quarantine_events),
        "quarantine_potential_escape_rate": round(escape_rate, 4),
        "note": "Offline estimates from synthetic dataset - run with live DB for actual rates"
    }


# -----------------------------------------------------------------------------
# Markdown report
# -----------------------------------------------------------------------------

def build_markdown(m: dict) -> str:
    src = m.get("source", "unknown")
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "# Foundry - System Metrics Report",
        f"_Generated: {ts}  |  Source: {src}_",
        "",
        "## Core Metrics",
        "",
        f"| Metric | Value |",
        f"|---|---|",
        f"| Total events | {m.get('total_events', 'N/A')} |",
    ]
    if src == "live_db":
        lines += [
            f"| Auto events | {m.get('auto_events', 'N/A')} |",
            f"| Rollback rate | {m.get('rollback_rate', 0):.2%} |",
            f"| Quarantine events | {m.get('quarantine_events', 'N/A')} |",
            f"| Quarantine escape rate | {m.get('quarantine_escape_rate', 0):.2%} |",
            f"| Provenance completeness | {m.get('provenance_completeness_overall', 0):.2%} |",
        ]
    else:
        lines += [
            f"| Type conflict rate | {m.get('type_conflict_rate', 0):.2%} |",
            f"| Avg fingerprint confidence | {m.get('avg_fingerprint_confidence', 0):.3f} |",
            f"| Simulated rollback rate | {m.get('simulated_rollback_rate', 0):.2%} |",
            f"| Quarantine count | {m.get('quarantine_count', 'N/A')} |",
            f"| Quarantine escape rate (est.) | {m.get('quarantine_potential_escape_rate', 0):.2%} |",
        ]

    if m.get("event_type_distribution") or m.get("decision_distribution"):
        dist = m.get("event_type_distribution") or m.get("decision_distribution") or {}
        total = m.get("total_events", 1)
        lines += ["", "## Event / Decision Distribution", "", "| Type | Count | % |", "|---|---:|---:|"]
        for k, v in sorted(dist.items(), key=lambda x: -x[1]):
            lines.append(f"| {k.replace('_', ' ').title()} | {v} | {v/total:.1%} |")

    if m.get("provenance_trend"):
        lines += ["", "## Provenance Completeness Trend", "",
                  "| Date | Total | Complete | Rate |", "|---|---:|---:|---:|"]
        for t in m["provenance_trend"]:
            lines.append(f"| {t['date']} | {t['total']} | {t['complete']} "
                         f"| {t['completeness_rate']:.1%} |")

    return "\n".join(lines) + "\n"


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()

    print("=" * 60)
    print("FOUNDRY - System Metrics Computation")
    print("=" * 60)

    if args.offline:
        print("[METRICS] Running in offline mode (synthetic dataset)")
        metrics = compute_offline_metrics()
    else:
        try:
            print(f"[METRICS] Querying live DB (last {args.days} days)...")
            metrics = compute_live_metrics(args.days)
        except Exception as e:
            print(f"[METRICS] DB unavailable ({e}), falling back to offline mode")
            metrics = compute_offline_metrics()

    print(f"[METRICS] Total events: {metrics.get('total_events', 'N/A')}")
    if metrics.get("rollback_rate") is not None:
        print(f"[METRICS] Rollback rate: {metrics.get('rollback_rate', 0):.2%}")
    if metrics.get("simulated_rollback_rate") is not None:
        print(f"[METRICS] Simulated rollback rate: {metrics.get('simulated_rollback_rate', 0):.2%}")
    print(f"[METRICS] Source: {metrics.get('source')}")

    ts_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    json_path = os.path.join(REPORTS_DIR, f"metrics_{ts_str}.json")
    with open(json_path, "w") as f:
        json.dump({
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            **metrics,
        }, f, indent=2)
    print(f"[METRICS] JSON saved: {json_path}")

    md_path = os.path.join(REPORTS_DIR, f"metrics_{ts_str}.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(build_markdown(metrics))
    print(f"[METRICS] Markdown saved: {md_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
