from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from boundary.embedding_store import get_all_class_embeddings
from core.connections import MemgraphConnection, TimescaleConnection
from core.governance import validate_provenance_completeness


def _run_stage3_gates() -> tuple[int, str]:
    script_path = Path(__file__).with_name("run_stage3_gates.py")
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, "-X", "utf8", str(script_path)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        cwd=script_path.parent,
        env=env,
    )
    output = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
    return proc.returncode, output


def _parse_gate_lines(output: str) -> list[str]:
    lines = []
    for line in output.splitlines():
        line = line.strip()
        if line.startswith("- gate"):
            lines.append(line)
    return lines


def _boundary_decisions_dump(ts: TimescaleConnection) -> list[dict]:
    return ts.fetch(
        """
        SELECT decision_id, timestamp, decision, confidence, overlap_scores, override_reason
        FROM class_boundary_decisions
        ORDER BY timestamp DESC
        LIMIT 20
        """
    )


def _stage3_events_dump(ts: TimescaleConnection) -> list[dict]:
    return ts.fetch(
        """
        SELECT event_type, severity, timestamp, before_state, after_state
        FROM ontology_change_events
        WHERE event_type IN ('class_deprecated', 'source_died', 'class_merged', 'type_conflict')
        ORDER BY timestamp DESC
        LIMIT 50
        """
    )


def _memgraph_state(mg: MemgraphConnection) -> list[dict]:
    classes = mg.fetch(
        """
        MATCH (c:ClassNode)
        RETURN c.class_id AS class_id,
               c.name AS name,
               c.canonical_name AS canonical_name,
               c.status AS status,
               c.version AS version,
               c.observation_count AS observation_count
        ORDER BY c.name
        """
    )
    output = []
    for cls in classes:
        props = mg.fetch(
            f"""
            MATCH (c:ClassNode {{class_id: '{cls['class_id']}'}})-[:HAS_PROPERTY]->(p:PropertyDescriptor)
            RETURN p.raw_name AS raw_name,
                   p.canonical_name AS canonical_name,
                   p.semantic_tag AS semantic_tag,
                   p.current_type AS current_type
            ORDER BY p.raw_name
            """
        )
        output.append({"class": cls, "properties": props})
    return output


def main():
    ts = TimescaleConnection()
    mg = MemgraphConnection()
    ts.ensure_schema()

    exit_code, output = _run_stage3_gates()
    gate_lines = _parse_gate_lines(output)
    decisions = _boundary_decisions_dump(ts)
    events = _stage3_events_dump(ts)
    embeddings = get_all_class_embeddings()
    memgraph_state = _memgraph_state(mg)
    provenance_summary = validate_provenance_completeness(
        timescale_conn=ts,
        since_utc=(datetime.now(timezone.utc) - timedelta(hours=1)).replace(tzinfo=None),
        include_human=False,
    )

    cascade_count_rows = ts.fetch(
        """
        SELECT COUNT(*) AS count
        FROM ontology_change_events
        WHERE before_state::text ILIKE '%parent_schema_change%'
        """
    )
    ghost_count_rows = mg.fetch("MATCH (c:ClassNode {status: 'ghost'}) RETURN count(c) AS count")
    cascade_count = int(cascade_count_rows[0]["count"]) if cascade_count_rows else 0
    ghost_count = int(ghost_count_rows[0]["count"]) if ghost_count_rows else 0

    reports_dir = Path(__file__).resolve().parents[1] / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    report_path = reports_dir / f"stage3_proof_{stamp}.md"
    log_path = reports_dir / f"stage3_proof_{stamp}.log"

    lines = [
        "# Stage 3 Proof Report",
        "",
        f"- Generated (UTC): {datetime.now(timezone.utc).isoformat()}",
        f"- Gate exit code: {exit_code}",
        f"- Stage 3 pass: {'yes' if exit_code == 0 else 'no'}",
        "",
        "## Gate Results",
    ]
    if gate_lines:
        lines.extend([f"- {line[2:]}" if line.startswith("- ") else f"- {line}" for line in gate_lines])
    else:
        lines.append("- No gate summary parsed")

    lines.extend([
        "",
        "## ClassBoundaryDecisions",
    ])
    if decisions:
        for row in decisions:
            lines.append(
                f"- {row['timestamp']} | decision={row['decision']} | confidence={row['confidence']} | source={row['override_reason']}"
            )
    else:
        lines.append("- No boundary decisions found")

    lines.extend([
        "",
        "## Stage 3 Events",
    ])
    if events:
        for row in events:
            lines.append(f"- {row['timestamp']} | {row['event_type']} | {row['severity']}")
    else:
        lines.append("- No stage3 events found")

    lines.extend([
        "",
        "## Qdrant Embedding Count Per Class",
    ])
    class_embedding_counts: dict[str, int] = {}
    for item in embeddings:
        name = str(item.get("name") or "unknown")
        class_embedding_counts[name] = class_embedding_counts.get(name, 0) + 1
    for name, count in sorted(class_embedding_counts.items()):
        lines.append(f"- {name}: {count}")

    lines.extend([
        "",
        "## Full Memgraph Class State",
    ])
    for item in memgraph_state:
        cls = item["class"]
        lines.append(
            f"- {cls['name']} [{cls['status']}] v{cls['version']} obs={cls['observation_count']} props={len(item['properties'])}"
        )

    lines.extend([
        "",
        "## Provenance Completeness",
        f"- Total events checked: {provenance_summary['total_events']}",
        f"- Complete events: {provenance_summary['complete_events']}",
        f"- Completeness rate: {provenance_summary['completeness_rate']}",
        f"- Pass: {'yes' if provenance_summary['passed'] else 'no'}",
        "",
        "## Provenance Incomplete Events",
    ])
    if provenance_summary["incomplete_events"]:
        for item in provenance_summary["incomplete_events"][:20]:
            lines.append(
                f"- {item['event_id']} | {item['event_type']} | missing={','.join(item['missing_fields'])}"
            )
    else:
        lines.append("- None")

    lines.extend([
        "",
        "## Counts",
        f"- Cascade warning count: {cascade_count}",
        f"- Ghost class count: {ghost_count}",
        "",
        "## Raw Gate Output",
        "```text",
        "(see companion .log file)",
        "```",
    ])

    report_path.write_text("\n".join(lines), encoding="utf-8")
    log_path.write_text(output, encoding="utf-8")

    print(f"[STAGE3-PROOF] Report: {report_path}")
    print(f"[STAGE3-PROOF] Raw log: {log_path}")
    print(f"[STAGE3-PROOF] STATUS: {'PASS' if exit_code == 0 else 'FAIL'}")
    sys.exit(0 if exit_code == 0 else 1)


if __name__ == "__main__":
    main()
