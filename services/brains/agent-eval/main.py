import asyncio
import json
import logging
import os
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Literal

import duckdb
import nats
from pydantic import BaseModel, Field

PROTO_DIR = Path(__file__).resolve().parents[3] / "contracts" / "gen" / "python"
if str(PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(PROTO_DIR))

from ecosystem.v1 import envelope_pb2  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("agent-eval")

NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4222")
NATS_TOKEN = os.getenv("NATS_TOKEN", "")
EVAL_DB_PATH = os.getenv("EVAL_DB_PATH", "/var/lib/ecosystem/eval_scores.db")
EVAL_JOURNAL_PATH = os.getenv("EVAL_JOURNAL_PATH", "")
COMPILE_SKILL_SUBJECT = os.getenv("COMPILE_SKILL_SUBJECT", "jobs.forger.compile_skill")
WORKSPACE_ID = os.getenv("EVAL_WORKSPACE_ID", "personal")


class ContextEnvelope(BaseModel):
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    workspace_id: str = Field(default="personal", pattern=r"^[a-z0-9_-]+$")
    auth_scope: Literal["read_only", "standard", "elevated"] = "standard"
    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


class EvalSummary(BaseModel):
    date: str
    trace_id: str
    total_events: int
    failure_count: int
    retry_spikes: int
    score: float
    repeated_workflows: list[dict[str, Any]]


Publisher = Callable[[str, bytes], Awaitable[None]]


def export_journal_24h(target_path: Path) -> Path:
    """Export last 24h of systemd journald logs as JSON lines."""
    cmd = ["journalctl", "--since", "24 hours ago", "-o", "json", "--no-pager"]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        log.warning("journalctl exited %d: %s", proc.returncode, proc.stderr.strip())
    target_path.write_text(proc.stdout, encoding="utf-8")
    return target_path


def analyze_logs_duckdb(ndjson_path: Path, trace_id: str) -> EvalSummary:
    """Query JSON journald logs with DuckDB for failures, retry spikes, and repeated workflows."""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if not ndjson_path.exists() or ndjson_path.stat().st_size == 0:
        return EvalSummary(
            date=today,
            trace_id=trace_id,
            total_events=0,
            failure_count=0,
            retry_spikes=0,
            score=100.0,
            repeated_workflows=[],
        )

    con = duckdb.connect(":memory:")
    try:
        path_sql = str(ndjson_path).replace("'", "''")
        con.execute(
            f"""
            CREATE TEMP TABLE raw_logs AS
            SELECT * FROM read_json_auto('{path_sql}', format='newline_delimited', ignore_errors=true)
            """
        )
        cols = {
            row[0].upper(): row[0]
            for row in con.execute("DESCRIBE raw_logs").fetchall()
        }

        msg_col = cols.get("MESSAGE", "NULL")
        prio_col = cols.get("PRIORITY", "NULL")
        trace_col = cols.get("TRACE_ID", "NULL")
        wf_col = cols.get("WORKFLOW", "NULL")

        total_events = con.execute("SELECT COUNT(*) FROM raw_logs").fetchone()[0]

        failure_count = con.execute(
            f"""
            SELECT COUNT(*) FROM raw_logs
            WHERE (TRY_CAST({prio_col} AS INTEGER) <= 3)
               OR LOWER(COALESCE(CAST({msg_col} AS VARCHAR), '')) LIKE '%error%'
               OR LOWER(COALESCE(CAST({msg_col} AS VARCHAR), '')) LIKE '%failed%'
            """
        ).fetchone()[0]

        retry_spikes = con.execute(
            f"""
            SELECT COUNT(*) FROM raw_logs
            WHERE LOWER(COALESCE(CAST({msg_col} AS VARCHAR), '')) LIKE '%retry%'
               OR LOWER(COALESCE(CAST({msg_col} AS VARCHAR), '')) LIKE '%failover%'
            """
        ).fetchone()[0]

        repeated_rows = con.execute(
            f"""
            SELECT
                COALESCE(CAST({wf_col} AS VARCHAR), CAST({msg_col} AS VARCHAR)) AS workflow_name,
                COUNT(*) AS run_count,
                COUNT(DISTINCT {trace_col}) AS distinct_traces
            FROM raw_logs
            WHERE COALESCE(CAST({wf_col} AS VARCHAR), '') <> ''
            GROUP BY workflow_name
            HAVING COUNT(*) >= 3
            ORDER BY run_count DESC
            """
        ).fetchall()

        repeated_workflows = [
            {
                "workflow": row[0],
                "count": int(row[1]),
                "distinct_traces": int(row[2]),
            }
            for row in repeated_rows
        ]
    finally:
        con.close()

    penalty = min(100.0, failure_count * 5.0 + retry_spikes * 2.0)
    score = round(max(0.0, 100.0 - penalty), 2)
    return EvalSummary(
        date=today,
        trace_id=trace_id,
        total_events=int(total_events),
        failure_count=int(failure_count),
        retry_spikes=int(retry_spikes),
        score=score,
        repeated_workflows=repeated_workflows,
    )


def write_score_sqlite(db_path: str, summary: EvalSummary) -> None:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_scores (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                eval_date TEXT NOT NULL,
                trace_id TEXT NOT NULL,
                total_events INTEGER NOT NULL,
                failure_count INTEGER NOT NULL,
                retry_spikes INTEGER NOT NULL,
                score REAL NOT NULL,
                repeated_workflows_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO daily_scores (
                eval_date, trace_id, total_events, failure_count,
                retry_spikes, score, repeated_workflows_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                summary.date,
                summary.trace_id,
                summary.total_events,
                summary.failure_count,
                summary.retry_spikes,
                summary.score,
                json.dumps(summary.repeated_workflows),
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        conn.commit()
    finally:
        conn.close()


async def default_publish(subject: str, payload: bytes) -> None:
    opts: dict[str, Any] = {"servers": [NATS_URL]}
    if NATS_TOKEN:
        opts["token"] = NATS_TOKEN
    nc = await nats.connect(**opts)
    try:
        js = nc.jetstream()
        await js.publish(subject, payload)
    finally:
        await nc.close()


async def run_eval(
    journal_path: Path | None = None,
    db_path: str = EVAL_DB_PATH,
    workspace_id: str = WORKSPACE_ID,
    publish: Publisher = default_publish,
) -> EvalSummary:
    envelope = ContextEnvelope(workspace_id=workspace_id, auth_scope="standard")

    cleanup_tmp = False
    if journal_path is None:
        if EVAL_JOURNAL_PATH:
            journal_path = Path(EVAL_JOURNAL_PATH)
        else:
            tmp = tempfile.NamedTemporaryFile(prefix="eval-journal-", suffix=".ndjson", delete=False)
            tmp.close()
            journal_path = export_journal_24h(Path(tmp.name))
            cleanup_tmp = True

    try:
        summary = analyze_logs_duckdb(journal_path, envelope.trace_id)
    finally:
        if cleanup_tmp and journal_path.exists():
            journal_path.unlink(missing_ok=True)

    write_score_sqlite(db_path, summary)

    for wf in summary.repeated_workflows:
        pb_event = envelope_pb2.CompileSkillEvent(
            envelope=envelope_pb2.ContextEnvelope(
                trace_id=envelope.trace_id,
                workspace_id=envelope.workspace_id,
                auth_scope=envelope_pb2.AUTH_SCOPE_STANDARD,
                timestamp=envelope.timestamp,
            ),
            service="agent-eval",
            workflow=wf["workflow"],
            count=int(wf["count"]),
            distinct_traces=int(wf["distinct_traces"]),
        )
        await publish(COMPILE_SKILL_SUBJECT, pb_event.SerializeToString())
        log.info("published %s for workflow=%s (count=%d)", COMPILE_SKILL_SUBJECT, wf["workflow"], wf["count"])

    log.info(
        "eval complete: events=%d failures=%d retries=%d score=%.2f",
        summary.total_events,
        summary.failure_count,
        summary.retry_spikes,
        summary.score,
    )
    return summary


if __name__ == "__main__":
    asyncio.run(run_eval())
