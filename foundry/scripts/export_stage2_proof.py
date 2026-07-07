"""
Exports a one-file Stage 2 proof report.

Report includes:
- Gate outcomes from run_stage2_gates.py
- PostgreSQL ontology event counts
- Latest MinIO rescue object names
- Stage 2 state verification snapshot
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.connections import MinioConnection, TimescaleConnection
from scripts.verify_stage2_state import verify


def _run_gates() -> tuple[int, str]:
    script_path = Path(__file__).with_name("run_stage2_gates.py")
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    process = subprocess.run(
        [sys.executable, "-X", "utf8", str(script_path)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        cwd=script_path.parent,
        env=env,
    )
    output = (process.stdout or "") + ("\n" + process.stderr if process.stderr else "")
    return process.returncode, output


def _parse_gate_summary(gate_output: str) -> list[tuple[str, str, str]]:
    results: list[tuple[str, str, str]] = []
    pattern = re.compile(r"^-\s+(Gate\s+\d+)\s+(.+?)\s+(PASS|FAIL)$")
    for line in gate_output.splitlines():
        match = pattern.match(line.strip())
        if match:
            gate_id, name, status = match.groups()
            results.append((gate_id, name.strip(), status))
    return results


def _get_event_counts() -> list[tuple[str, int]]:
    ts = TimescaleConnection()
    ts.ensure_schema()
    rows = ts.fetch(
        """
        SELECT event_type, COUNT(*) AS count
        FROM ontology_change_events
        GROUP BY event_type
        ORDER BY event_type
        """
    )
    return [(str(row["event_type"]), int(row["count"])) for row in rows]


def _get_recent_rescue_objects(limit: int = 20) -> list[str]:
    minio = MinioConnection()
    minio.ensure_bucket()
    objects = list(minio.get_client().list_objects(minio.bucket, prefix="rescue/", recursive=True))
    names = [obj.object_name for obj in objects]
    names.sort(reverse=True)
    return names[:limit]


def _write_report(
    report_path: Path,
    gate_exit_code: int,
    gate_results: list[tuple[str, str, str]],
    event_counts: list[tuple[str, int]],
    rescue_objects: list[str],
    verify_passed: bool,
    verify_details: dict,
):
    timestamp = datetime.now(timezone.utc).isoformat()
    all_passed = gate_exit_code == 0 and gate_results and all(status == "PASS" for _, _, status in gate_results)

    lines: list[str] = []
    lines.append("# Stage 2 Proof Report")
    lines.append("")
    lines.append(f"- Generated (UTC): {timestamp}")
    lines.append(f"- Gate exit code: {gate_exit_code}")
    lines.append(f"- Gates all passed: {'yes' if all_passed else 'no'}")
    lines.append(f"- Final state verify passed: {'yes' if verify_passed else 'no'}")
    lines.append("")

    lines.append("## Gate Outcomes")
    if gate_results:
        for gate_id, name, status in gate_results:
            lines.append(f"- {gate_id} {name}: {status}")
    else:
        lines.append("- No gate summary parsed from output")
    lines.append("")

    lines.append("## PostgreSQL Event Counts")
    if event_counts:
        for event_type, count in event_counts:
            lines.append(f"- {event_type}: {count}")
    else:
        lines.append("- No ontology_change_events rows found")
    lines.append("")

    lines.append("## MinIO Rescue Objects (latest)")
    if rescue_objects:
        for name in rescue_objects:
            lines.append(f"- {name}")
    else:
        lines.append("- No rescue objects found")
    lines.append("")

    lines.append("## Stage 2 State Snapshot")
    for key in ["prop_count", "semantic_count", "confidence_count", "paired_count", "event_count"]:
        value = verify_details.get(key, "n/a")
        lines.append(f"- {key}: {value}")
    lines.append("")

    lines.append("## Raw Gate Output")
    lines.append("```text")
    lines.append("(see companion .log file)")
    lines.append("```")

    report_path.write_text("\n".join(lines), encoding="utf-8")


def main():
    root = Path(__file__).resolve().parents[1]
    reports_dir = root / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    gate_exit_code, gate_output = _run_gates()
    gate_results = _parse_gate_summary(gate_output)
    event_counts = _get_event_counts()
    rescue_objects = _get_recent_rescue_objects()
    verify_passed, verify_details = verify()

    report_path = reports_dir / f"stage2_proof_{stamp}.md"
    log_path = reports_dir / f"stage2_proof_{stamp}.log"

    _write_report(
        report_path,
        gate_exit_code,
        gate_results,
        event_counts,
        rescue_objects,
        verify_passed,
        verify_details,
    )
    log_path.write_text(gate_output, encoding="utf-8")

    print(f"[STAGE2-PROOF] Report: {report_path}")
    print(f"[STAGE2-PROOF] Raw log: {log_path}")
    if gate_exit_code == 0 and verify_passed:
        print("[STAGE2-PROOF] STATUS: PASS")
        sys.exit(0)

    print("[STAGE2-PROOF] STATUS: FAIL")
    sys.exit(1)


if __name__ == "__main__":
    main()
