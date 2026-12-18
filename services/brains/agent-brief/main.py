import asyncio
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Literal

import httpx
import nats
from pydantic import BaseModel, Field
from pydantic_ai import Agent
from pydantic_ai.models.openai import OpenAIChatModel
from pydantic_ai.providers.openai import OpenAIProvider

PROTO_DIR = Path(__file__).resolve().parents[3] / "contracts" / "gen" / "python"
if str(PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(PROTO_DIR))

from ecosystem.v1 import envelope_pb2  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("agent-brief")

LLM_GATEWAY_BASE_URL = os.getenv("LLM_GATEWAY_BASE_URL", "http://127.0.0.1:8090/v1")
LLM_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-20b")
MCP_VAULT_URL = os.getenv("MCP_VAULT_URL", "http://127.0.0.1:8092/mcp")
MCP_DEV_URL = os.getenv("MCP_DEV_URL", "http://127.0.0.1:8094/mcp")
NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4222")
NATS_TOKEN = os.getenv("NATS_TOKEN", "")
BRIEF_SUBJECT = os.getenv("BRIEF_SUBJECT", "events.brief.daily")
WORKSPACE_ID = os.getenv("BRIEF_WORKSPACE_ID", "personal")


class ContextEnvelope(BaseModel):
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    workspace_id: str = Field(default="personal", pattern=r"^[a-z0-9_-]+$")
    auth_scope: Literal["read_only", "standard", "elevated"] = "read_only"
    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


class BriefDigest(BaseModel):
    bullets: list[str] = Field(min_length=5, max_length=5)
    scope_creep_flags: list[str] = Field(default_factory=list)


VaultFetcher = Callable[[str], Awaitable[dict[str, Any]]]
DevFetcher = Callable[[], Awaitable[dict[str, Any]]]
DigestGenerator = Callable[[dict[str, Any], dict[str, Any]], Awaitable[BriefDigest]]
Publisher = Callable[[str, bytes], Awaitable[None]]


async def call_mcp_tool(url: str, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    rpc_body = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(url, json=rpc_body)
        resp.raise_for_status()
        data = resp.json()
        if "error" in data:
            raise RuntimeError(f"MCP error from {name}: {data['error']}")
        text = data["result"]["content"][0]["text"]
        return json.loads(text)


async def default_fetch_vault(workspace_id: str) -> dict[str, Any]:
    return await call_mcp_tool(
        MCP_VAULT_URL,
        "vault_search",
        {"workspace_id": workspace_id, "query": "todo OR plan OR active", "limit": 10},
    )


async def default_fetch_dev() -> dict[str, Any]:
    git_res = await call_mcp_tool(
        MCP_DEV_URL,
        "git_prepush_check",
        {"checks": ["git_status"]},
    )
    out: dict[str, Any] = {"git": git_res}
    log_host = os.getenv("BRIEF_LOG_HOST", "")
    log_unit = os.getenv("BRIEF_LOG_UNIT", "")
    if log_host and log_unit:
        out["logs"] = await call_mcp_tool(
            MCP_DEV_URL,
            "tail_remote_logs",
            {"host": log_host, "source": "journalctl", "unit": log_unit, "lines": 40},
        )
    return out


async def default_generate_digest(
    vault_data: dict[str, Any], dev_data: dict[str, Any]
) -> BriefDigest:
    provider = OpenAIProvider(
        base_url=LLM_GATEWAY_BASE_URL,
        api_key=os.getenv("LLM_GATEWAY_API_KEY", "gateway-local"),
    )
    model = OpenAIChatModel(LLM_MODEL, provider=provider)
    agent = Agent(
        model,
        output_type=BriefDigest,
        system_prompt=(
            "You are an executive engineering briefing assistant. "
            "Produce exactly 5 concise bullets summarizing workspace notes, git/service status, "
            "and priorities. Flag any potential scope creep in scope_creep_flags."
        ),
    )
    prompt = (
        f"Workspace notes:\n{json.dumps(vault_data, indent=2)}\n\n"
        f"Git & service logs:\n{json.dumps(dev_data, indent=2)}"
    )
    result = await agent.run(prompt)
    return result.output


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


async def run_brief(
    workspace_id: str = WORKSPACE_ID,
    fetch_vault: VaultFetcher = default_fetch_vault,
    fetch_dev: DevFetcher = default_fetch_dev,
    generate_digest: DigestGenerator = default_generate_digest,
    publish: Publisher = default_publish,
) -> dict[str, Any]:
    envelope = ContextEnvelope(workspace_id=workspace_id, auth_scope="read_only")
    vault_data, dev_data = await asyncio.gather(
        fetch_vault(workspace_id),
        fetch_dev(),
    )
    digest = await generate_digest(vault_data, dev_data)

    pb_event = envelope_pb2.DailyBriefEvent(
        envelope=envelope_pb2.ContextEnvelope(
            trace_id=envelope.trace_id,
            workspace_id=envelope.workspace_id,
            auth_scope=envelope_pb2.AUTH_SCOPE_READ_ONLY,
            timestamp=envelope.timestamp,
        ),
        service="agent-brief",
        bullets=digest.bullets,
        scope_creep_flags=digest.scope_creep_flags,
    )
    await publish(BRIEF_SUBJECT, pb_event.SerializeToString())
    log.info("published daily brief to %s (trace_id=%s)", BRIEF_SUBJECT, envelope.trace_id)
    return {
        **envelope.model_dump(),
        "service": "agent-brief",
        "digest": digest.model_dump(),
    }


if __name__ == "__main__":
    asyncio.run(run_brief())
