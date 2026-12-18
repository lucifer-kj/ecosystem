import pytest

from main import BriefDigest, envelope_pb2, run_brief


@pytest.mark.asyncio
async def test_run_brief_publishes_5_bullet_digest_and_scope_flags():
    published: list[tuple[str, bytes]] = []

    async def mock_vault(workspace_id: str) -> dict:
        assert workspace_id == "personal"
        return {"results": [{"title": "Sprint", "content": "Add extra dashboard"}]}

    async def mock_dev() -> dict:
        return {"git": {"passed": True, "results": [{"stdout": "M main.py"}]}}

    async def mock_digest(vault_data: dict, dev_data: dict) -> BriefDigest:
        return BriefDigest(
            bullets=[
                "1. Vault has 1 active note.",
                "2. Git working tree has 1 modified file.",
                "3. All pre-push checks passed.",
                "4. No service errors in logs.",
                "5. Focus on Phase 4 completion.",
            ],
            scope_creep_flags=["Unplanned dashboard item in Sprint note"],
        )

    async def mock_publish(subject: str, payload: bytes) -> None:
        published.append((subject, payload))

    event = await run_brief(
        workspace_id="personal",
        fetch_vault=mock_vault,
        fetch_dev=mock_dev,
        generate_digest=mock_digest,
        publish=mock_publish,
    )

    assert len(published) == 1
    subject, raw = published[0]
    assert subject == "events.brief.daily"
    pb = envelope_pb2.DailyBriefEvent.FromString(raw)
    assert pb.envelope.workspace_id == "personal"
    assert pb.envelope.auth_scope == envelope_pb2.AUTH_SCOPE_READ_ONLY
    assert len(pb.bullets) == 5
    assert list(pb.scope_creep_flags) == ["Unplanned dashboard item in Sprint note"]
    assert event["trace_id"] == pb.envelope.trace_id
