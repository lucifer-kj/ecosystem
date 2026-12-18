import json
import sqlite3
from pathlib import Path

import pytest

from main import envelope_pb2, run_eval


@pytest.mark.asyncio
async def test_run_eval_duckdb_sqlite_and_compile_skill_event(tmp_path: Path):
    journal_file = tmp_path / "journal.ndjson"
    rows = [
        {"PRIORITY": "6", "TRACE_ID": "t1", "WORKFLOW": "deploy-check", "MESSAGE": "ok"},
        {"PRIORITY": "6", "TRACE_ID": "t2", "WORKFLOW": "deploy-check", "MESSAGE": "ok"},
        {"PRIORITY": "6", "TRACE_ID": "t3", "WORKFLOW": "deploy-check", "MESSAGE": "ok"},
        {"PRIORITY": "6", "TRACE_ID": "t4", "WORKFLOW": "one-off-task", "MESSAGE": "ok"},
        {"PRIORITY": "3", "TRACE_ID": "t5", "WORKFLOW": "one-off-task", "MESSAGE": "worker failed: timeout"},
        {"PRIORITY": "4", "TRACE_ID": "t6", "WORKFLOW": "", "MESSAGE": "groq retry failover"},
    ]
    journal_file.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    db_path = str(tmp_path / "eval.db")
    published: list[tuple[str, bytes]] = []

    async def mock_publish(subject: str, payload: bytes) -> None:
        published.append((subject, payload))

    summary = await run_eval(
        journal_path=journal_file,
        db_path=db_path,
        workspace_id="client_a",
        publish=mock_publish,
    )

    assert summary.total_events == 6
    assert summary.failure_count == 1
    assert summary.retry_spikes == 1
    assert summary.score == 93.0
    assert len(summary.repeated_workflows) == 1
    assert summary.repeated_workflows[0]["workflow"] == "deploy-check"
    assert summary.repeated_workflows[0]["count"] == 3

    # Verify SQLite daily_scores row
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT total_events, failure_count, retry_spikes, score FROM daily_scores"
    ).fetchone()
    conn.close()
    assert row == (6, 1, 1, 93.0)

    # Verify NATS compile_skill event published only for deploy-check (3+ runs)
    assert len(published) == 1
    subject, raw = published[0]
    assert subject == "jobs.forger.compile_skill"
    pb = envelope_pb2.CompileSkillEvent.FromString(raw)
    assert pb.envelope.workspace_id == "client_a"
    assert pb.workflow == "deploy-check"
    assert pb.count == 3
