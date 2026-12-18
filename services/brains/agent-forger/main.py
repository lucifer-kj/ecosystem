import asyncio
import json
import logging
import os
import signal
import sys
from pathlib import Path
from typing import Optional

import httpx
import nats
from pydantic import BaseModel

PROTO_DIR = Path(__file__).resolve().parents[3] / "contracts" / "gen" / "python"
if str(PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(PROTO_DIR))

from ecosystem.v1 import envelope_pb2  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [agent-forger] %(levelname)s %(message)s",
)
log = logging.getLogger("agent-forger")


class ContextEnvelope(BaseModel):
    trace_id: str
    workspace_id: str = "personal"
    auth_scope: str = "standard"
    idempotency_key: str = ""
    timestamp: str = ""
    channel: str = "http"
    sender_id: str = ""
    chat_id: Optional[str] = None
    text: str
    tier: Optional[str] = None


async def search_vault(client: httpx.AsyncClient, vault_url: str, workspace_id: str, query: str) -> tuple[str, int]:
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "vault_search",
            "arguments": {"workspace_id": workspace_id, "query": query, "limit": 3},
        },
    }
    try:
        resp = await client.post(f"{vault_url}/mcp", json=payload, timeout=5.0)
        resp.raise_for_status()
        data = resp.json()
        text = data.get("result", {}).get("content", [{}])[0].get("text", "{}")
        results = json.loads(text).get("results", [])
        if not results:
            return "", 0
        snippets = [f"- [{r['title'] or r['doc_id']}]: {r['content']}" for r in results]
        return "\n".join(snippets), len(results)
    except Exception as exc:
        log.warning("vault_search failed: %s", exc)
        return "", 0


STATIC_SYSTEM_PROMPT = (
    "You are Agent Forger in a 4GB VPS ecosystem.\n"
    "Clarity Gate: If a request is ambiguous and a safe assumption exists, state it in 1 line and proceed; otherwise ask 1 focused question.\n"
    "Communication Modes: Adapt cleanly across Conversational (direct Q&A), Planning (concise numbered steps), "
    "Execution (brief progress), Approval (state impact before authorization), and Reporting (verified outcomes and blockers)."
)


async def call_gateway(
    client: httpx.AsyncClient,
    gateway_url: str,
    tier: str,
    vault_ctx: str,
    user_text: str,
) -> tuple[str, str, str]:
    user_content = user_text
    if vault_ctx:
        user_content = f"Workspace context (mcp-vault):\n{vault_ctx}\n\nRequest:\n{user_text}"

    payload = {
        "tier": tier or "fast",
        "messages": [
            {"role": "system", "content": STATIC_SYSTEM_PROMPT},
            {"role": "user", "content": user_content},
        ],
    }
    resp = await client.post(f"{gateway_url}/v1/chat/completions", json=payload, timeout=45.0)
    resp.raise_for_status()
    provider = resp.headers.get("X-LLM-Provider", "unknown")
    data = resp.json()
    model = data.get("model", "")
    reply = data["choices"][0]["message"]["content"].strip()
    return reply, provider, model


async def main() -> None:
    nats_url = os.getenv("NATS_URL", "nats://127.0.0.1:4222")
    nats_token = os.getenv("NATS_TOKEN", "")
    gateway_url = os.getenv("GATEWAY_URL", "http://127.0.0.1:8090")
    vault_url = os.getenv("VAULT_URL", "http://127.0.0.1:8092")

    nc = await nats.connect(nats_url, token=nats_token or None, name="agent-forger")
    js = nc.jetstream()
    results_kv = await js.key_value("results")

    sub = await js.pull_subscribe(
        "jobs.dispatch.agent-forger",
        durable="agent-forger",
        stream="JOBS",
    )
    skill_sub = await js.pull_subscribe(
        "jobs.forger.compile_skill",
        durable="agent-forger-skills",
        stream="JOBS",
    )
    log.info("connected to NATS %s, consuming jobs.dispatch.agent-forger & jobs.forger.compile_skill", nats_url)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    async def handle_skill_compilations(http_client: httpx.AsyncClient) -> None:
        while not stop_event.is_set():
            try:
                smsgs = await skill_sub.fetch(1, timeout=2.0)
            except nats.errors.TimeoutError:
                continue
            except Exception as exc:
                log.warning("skill fetch error: %s", exc)
                await asyncio.sleep(1.0)
                continue
            for smsg in smsgs:
                try:
                    ev = envelope_pb2.CompileSkillEvent.FromString(smsg.data)
                    ws = ev.envelope.workspace_id or "personal"
                    slug = "".join(c if c.isalnum() or c == "-" else "-" for c in ev.workflow.lower()).strip("-") or "workflow"
                    draft_id = f"draft-strategy-{slug}"
                    synth_prompt = (
                        f"Synthesize a concise (< 200 words) Strategy Card for workflow '{ev.workflow}' "
                        f"(ran {ev.count} times across {ev.distinct_traces} traces). "
                        "Use bullet points for: Trigger, Steps, Guardrails."
                    )
                    card_content = f"- Trigger: @{slug}\n- Steps: Run {ev.workflow} and summarize.\n- Guardrails: Verify inputs."
                    try:
                        gw_resp = await http_client.post(
                            f"{gateway_url}/v1/chat/completions",
                            json={
                                "tier": "fast",
                                "messages": [
                                    {"role": "system", "content": "Output only a concise <200-word markdown strategy card."},
                                    {"role": "user", "content": synth_prompt},
                                ],
                            },
                            timeout=15.0,
                        )
                        if gw_resp.status_code == 200:
                            card_content = gw_resp.json()["choices"][0]["message"]["content"]
                    except Exception as gw_exc:
                        log.warning("strategy synthesis fallback: %s", gw_exc)

                    payload = {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "vault_upsert",
                            "arguments": {
                                "workspace_id": "system",
                                "doc_id": draft_id,
                                "title": f"Draft Strategy: {ev.workflow}",
                                "content": card_content,
                                "tags": "draft",
                            },
                        },
                    }
                    await http_client.post(f"{vault_url}/mcp", json=payload, timeout=5.0)
                    await js.publish(
                        "events.forger.draft",
                        json.dumps({"doc_id": f"system:{draft_id}", "title": f"Draft Strategy: {ev.workflow}", "workspace_id": ws}).encode(),
                    )
                    await smsg.ack()
                    log.info("saved draft strategy %s for workflow=%s", draft_id, ev.workflow)
                except Exception as exc:
                    log.error("compile_skill handling failed: %s", exc)
                    await smsg.nak()

    async with httpx.AsyncClient() as http_client:
        skill_task = asyncio.create_task(handle_skill_compilations(http_client))
        while not stop_event.is_set():
            try:
                msgs = await sub.fetch(1, timeout=2.0)
            except nats.errors.TimeoutError:
                continue
            except Exception as exc:
                log.error("fetch error: %s", exc)
                await asyncio.sleep(1.0)
                continue

            for msg in msgs:
                try:
                    pb_env = envelope_pb2.ContextEnvelope.FromString(msg.data)
                    env = ContextEnvelope(
                        trace_id=pb_env.trace_id,
                        workspace_id=pb_env.workspace_id or "personal",
                        auth_scope=envelope_pb2.AuthScope.Name(pb_env.auth_scope)
                        .removeprefix("AUTH_SCOPE_")
                        .lower(),
                        idempotency_key=pb_env.idempotency_key,
                        timestamp=pb_env.timestamp,
                        channel=pb_env.channel or "http",
                        sender_id=pb_env.sender_id,
                        chat_id=pb_env.chat_id or None,
                        text=pb_env.text,
                        tier=pb_env.tier or None,
                    )
                    vault_ctx, vault_hits = await search_vault(http_client, vault_url, env.workspace_id, env.text)
                    reply, provider, model = await call_gateway(
                        http_client, gateway_url, env.tier or "fast", vault_ctx, env.text
                    )
                    event_payload = json.dumps({
                        "status": "done",
                        "trace_id": env.trace_id,
                        "workspace_id": env.workspace_id,
                        "channel": env.channel,
                        "chat_id": env.chat_id or "",
                        "vault_hits": vault_hits,
                        "provider": provider,
                        "model": model,
                        "reply": reply,
                    }).encode()
                    await results_kv.put(env.trace_id, event_payload)

                    pb_reply = envelope_pb2.AgentReplyEvent(
                        envelope=pb_env,
                        status="done",
                        vault_hits=vault_hits,
                        provider=provider,
                        model=model,
                        reply=reply,
                    )
                    await js.publish("events.agent.reply", pb_reply.SerializeToString())
                    await msg.ack()
                    log.info("processed trace_id=%s provider=%s model=%s", env.trace_id, provider, model)
                except Exception as exc:
                    log.error("job processing failed: %s", exc)
                    await js.publish("dlq.agent-forger", msg.data)
                    await msg.ack()
        skill_task.cancel()

    await nc.drain()


if __name__ == "__main__":
    asyncio.run(main())
