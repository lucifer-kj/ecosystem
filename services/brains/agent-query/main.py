import asyncio
import json
import logging
import os
import signal
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Literal

import httpx
import nats
from pydantic import BaseModel, Field

PROTO_DIR = Path(__file__).resolve().parents[3] / "contracts" / "gen" / "python"
if str(PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(PROTO_DIR))

from ecosystem.v1 import envelope_pb2, worker_pb2  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("agent-query")
LOG_DIR = os.getenv("LOG_DIR", "/var/lib/ecosystem/logs")


def log_event(event: str, trace_id: str, **fields: Any) -> None:
    """Append a structured JSONL event for analytics/debugging without failing requests."""
    rec = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "service": "agent-query",
        "event": event,
        "trace_id": trace_id,
        **fields,
    }
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(os.path.join(LOG_DIR, "agent-query.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception as exc:
        log.warning("log_event write failed: %s", exc)

LLM_GATEWAY_URL = os.getenv("LLM_GATEWAY_URL", "http://127.0.0.1:8090/v1/chat/completions")
MCP_VAULT_URL = os.getenv("MCP_VAULT_URL", "http://127.0.0.1:8092/mcp")
JOB_SPAWNER_URL = os.getenv("JOB_SPAWNER_URL", "http://127.0.0.1:8093")
NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4222")
NATS_TOKEN = os.getenv("NATS_TOKEN", "")
QUERY_SUBJECT = os.getenv("QUERY_SUBJECT", "jobs.dispatch.query")


class ContextEnvelope(BaseModel):
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    workspace_id: str = Field(default="personal", pattern=r"^[a-z0-9_-]+$")
    auth_scope: Literal["read_only", "standard", "elevated"] = "standard"
    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


class QueryRequest(BaseModel):
    trace_id: str | None = None
    workspace_id: str = "personal"
    auth_scope: Literal["read_only", "standard", "elevated"] = "standard"
    timestamp: str | None = None
    query: str = Field(min_length=1)

    def to_envelope(self) -> ContextEnvelope:
        return ContextEnvelope(
            trace_id=self.trace_id or str(uuid.uuid4()),
            workspace_id=self.workspace_id,
            auth_scope=self.auth_scope,
            timestamp=self.timestamp or datetime.now(timezone.utc).isoformat(),
        )


LLMCaller = Callable[[str, list[dict[str, str]]], Awaitable[str]]
VaultSearcher = Callable[[ContextEnvelope, str], Awaitable[dict[str, Any]]]
BrowserSearcher = Callable[[ContextEnvelope, str], Awaitable[list[dict[str, Any]]]]


async def default_llm_call(tier: str, messages: list[dict[str, str]]) -> str:
    timeout_s = 20.0 if tier == "fast" else 75.0
    async with httpx.AsyncClient(timeout=timeout_s) as client:
        resp = await client.post(
            LLM_GATEWAY_URL,
            json={"tier": tier, "messages": messages},
        )
        resp.raise_for_status()
        data = resp.json()
        return data["choices"][0]["message"]["content"]


async def default_vault_search(envelope: ContextEnvelope, query: str) -> dict[str, Any]:
    rpc_body = {
        "jsonrpc": "2.0",
        "id": envelope.trace_id,
        "method": "tools/call",
        "params": {
            "name": "vault_search",
            "arguments": {
                "workspace_id": envelope.workspace_id,
                "query": query,
                "limit": 5,
            },
        },
    }
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(MCP_VAULT_URL, json=rpc_body)
        resp.raise_for_status()
        payload = resp.json()
        text = payload["result"]["content"][0]["text"]
        return json.loads(text)


async def default_browser_search(
    envelope: ContextEnvelope, sub_query: str
) -> list[dict[str, Any]]:
    sub_trace_req = f"{envelope.trace_id}-{uuid.uuid4().hex[:8]}"
    log_event("browser_dispatch", envelope.trace_id, sub_trace=sub_trace_req, sub_query=sub_query)
    try:
        async with httpx.AsyncClient(timeout=45.0) as client:
            dispatch_resp = await client.post(
                f"{JOB_SPAWNER_URL}/dispatch",
                json={
                    "worker": "worker-browser",
                    "trace_id": sub_trace_req,
                    "payload": {
                        "action": "search",
                        "query": sub_query,
                        "envelope": envelope.model_dump(),
                    },
                },
            )
            dispatch_resp.raise_for_status()
            sub_trace = dispatch_resp.json()["trace_id"]

            for _ in range(35):
                await asyncio.sleep(1.0)
                res = await client.get(
                    f"{JOB_SPAWNER_URL}/result", params={"trace_id": sub_trace}
                )
                if res.status_code == 202:
                    continue
                if res.status_code >= 400:
                    log_event("browser_error", envelope.trace_id, sub_trace=sub_trace, status=res.status_code, body=res.text[:300])
                    return []
                data = res.json()
                results = data.get("results", [data] if isinstance(data, dict) else [])
                log_event("browser_result", envelope.trace_id, sub_trace=sub_trace, count=len(results))
                return results
            log_event("browser_timeout", envelope.trace_id, sub_trace=sub_trace, sub_query=sub_query)
            return []
    except Exception as exc:
        log_event("browser_exception", envelope.trace_id, sub_trace=sub_trace_req, error=str(exc))
        return []


def parse_classification(raw: str, original_query: str) -> tuple[str, list[str]]:
    """Parse classifier JSON; falls back safely if model returns plain text."""
    cleaned = raw.strip()
    if cleaned.startswith("```"):
        cleaned = cleaned.strip("`").lstrip("json").strip()
    try:
        parsed = json.loads(cleaned)
        complexity = str(parsed.get("complexity", "simple")).lower()
        if complexity not in ("simple", "complex"):
            complexity = "simple"
        sub_queries = [
            str(q).strip()
            for q in parsed.get("sub_queries", [])
            if str(q).strip()
        ]
        if complexity == "complex":
            if len(sub_queries) < 3:
                sub_queries = (
                    sub_queries
                    + [
                        f"{original_query} overview",
                        f"{original_query} recent updates",
                        f"{original_query} technical details",
                    ]
                )[:3]
            elif len(sub_queries) > 5:
                sub_queries = sub_queries[:5]
        return complexity, sub_queries
    except json.JSONDecodeError:
        if "complex" in cleaned.lower():
            return "complex", [
                f"{original_query} overview",
                f"{original_query} comparison",
                f"{original_query} technical details",
            ]
        return "simple", []


def deduplicate_results(batches: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for batch in batches:
        for item in batch:
            key = str(
                item.get("url")
                or item.get("title")
                or item.get("snippet")
                or json.dumps(item, sort_keys=True)
            ).strip().lower()
            if not key or key in seen:
                continue
            seen.add(key)
            unique.append(item)
    return unique


async def process_query(
    req: QueryRequest,
    llm_call: LLMCaller = default_llm_call,
    vault_search: VaultSearcher = default_vault_search,
    browser_search: BrowserSearcher = default_browser_search,
    on_progress: Any = None,
) -> dict[str, Any]:
    envelope = req.to_envelope()
    async def emit(msg: str) -> None:
        if on_progress is not None:
            await on_progress(msg)

    await emit("Classifying query complexity...")
    gate_prompt = (
        "Classify the user query as 'simple' (local knowledge lookup) or 'complex' "
        "(multi-source web research). If complex, provide 3 to 5 focused sub_queries. "
        'Respond strictly in JSON: {"complexity": "simple"|"complex", "sub_queries": [...]}.'
    )
    gate_raw = await llm_call(
        "fast",
        [
            {"role": "system", "content": gate_prompt},
            {"role": "user", "content": req.query},
        ],
    )
    complexity, sub_queries = parse_classification(gate_raw, req.query)

    if complexity == "simple":
        await emit("Searching mcp-vault memory...")
        vault_res = await vault_search(envelope, req.query)
        reply = json.dumps(vault_res, indent=2)
        return {
            "status": "done",
            "mode": "simple",
            "envelope": envelope.model_dump(),
            "vault_results": vault_res,
            "reply": reply,
        }

    # Complex research path: fan out 3-5 sub-queries concurrently carrying parent ContextEnvelope
    await emit(f"Fanning out {len(sub_queries)} web research sub-queries...")
    tasks = [browser_search(envelope, sq) for sq in sub_queries]
    batches = await asyncio.gather(*tasks)
    deduped = deduplicate_results(list(batches))

    await emit(f"Synthesizing grounded brief from {len(deduped)} sources...")
    synthesis_prompt = (
        f"Synthesize a clear, well-structured answer (use concise Markdown tables for comparisons, never put URLs inside tables) for the query:\n{req.query}\n\n"
        f"Research findings (deduplicated):\n{json.dumps(deduped, indent=2)}"
    )
    answer = await llm_call(
        "deep",
        [
            {
                "role": "system",
                "content": (
                    "You are a strict, evidence-grounded research synthesizer. "
                    "Use clean [1], [2] citations (never [1†L1-L2]). Never put raw URLs in tables and never add a Sources section (one is appended automatically). "
                    "Never invent URLs, numbers, or claims. If a fact is missing, state 'Not found in fetched sources.'"
                ),
            },
            {"role": "user", "content": synthesis_prompt},
        ],
    )

    sources_lines: list[str] = []
    seen_urls: set[str] = set()
    for item in deduped:
        u = str(item.get("url") or "").strip()
        title = str(item.get("title") or "Source").strip()
        if not u or u in seen_urls:
            continue
        seen_urls.add(u)
        if u.startswith("http:///go/") or len(u) > 120:
            sources_lines.append(f"- [{len(sources_lines)+1}] {title}")
        else:
            sources_lines.append(f"- [{len(sources_lines)+1}] {title} — {u}")
        if len(sources_lines) >= 8:
            break
    reply = answer
    if sources_lines:
        reply = answer.rstrip() + "\n\n### Sources\n" + "\n".join(sources_lines)

    return {
        "status": "done",
        "mode": "complex",
        "envelope": envelope.model_dump(),
        "sub_queries": sub_queries,
        "source_count": len(deduped),
        "answer": answer,
        "reply": reply,
    }


async def run_service() -> None:
    connect_opts: dict[str, Any] = {"servers": [NATS_URL]}
    if NATS_TOKEN:
        connect_opts["token"] = NATS_TOKEN
    nc = await nats.connect(**connect_opts)
    js = nc.jetstream()

    sub = await js.pull_subscribe(QUERY_SUBJECT, durable="agent-query")
    results_kv = await js.key_value("results")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    log.info("agent-query subscribed to %s", QUERY_SUBJECT)
    try:
        while not stop_event.is_set():
            try:
                msgs = await sub.fetch(1, timeout=2.0)
            except nats.errors.TimeoutError:
                continue
            for msg in msgs:
                try:
                    query_text = ""
                    pb_env = envelope_pb2.ContextEnvelope()
                    try:
                        pb_req = worker_pb2.QueryJobRequest.FromString(msg.data)
                        if pb_req.query:
                            query_text = pb_req.query
                            pb_env = pb_req.envelope
                    except Exception:
                        pass
                    if not query_text:
                        pb_env.ParseFromString(msg.data)
                        query_text = pb_env.text

                    scope_name = envelope_pb2.AuthScope.Name(pb_env.auth_scope).removeprefix("AUTH_SCOPE_").lower()
                    if scope_name not in ("read_only", "standard", "elevated"):
                        scope_name = "standard"
                    req = QueryRequest(
                        trace_id=pb_env.trace_id or None,
                        workspace_id=pb_env.workspace_id or "personal",
                        auth_scope=scope_name,  # type: ignore[arg-type]
                        timestamp=pb_env.timestamp or None,
                        query=query_text,
                    )
                    tid = req.trace_id or ""
                    log_event("query_received", tid, workspace_id=req.workspace_id, query=req.query)
                    async def pub_progress(line: str, _tid: str = tid) -> None:
                        if _tid:
                            await nc.publish(f"events.progress.{_tid}", line.encode("utf-8"))

                    async def keep_alive() -> None:
                        while True:
                            await asyncio.sleep(10.0)
                            await msg.in_progress()

                    hb = asyncio.create_task(keep_alive())
                    try:
                        out = await process_query(req, on_progress=pub_progress)
                    finally:
                        hb.cancel()
                        try:
                            await hb
                        except asyncio.CancelledError:
                            pass
                    encoded_json = json.dumps(out).encode("utf-8")
                    trace_id = out["envelope"]["trace_id"]
                    await results_kv.put(trace_id, encoded_json)
                    log_event("query_done", trace_id, mode=out.get("mode"), source_count=out.get("source_count", 0))
                    pb_res = worker_pb2.WorkerJobResult(
                        envelope=pb_env,
                        worker="agent-query",
                        status="done",
                        output_json=encoded_json,
                    )
                    await js.publish("events.query.done", pb_res.SerializeToString())
                    await msg.ack()
                except Exception as exc:
                    log.exception("query processing failed: %s", exc)
                    tid_err = pb_env.trace_id if "pb_env" in locals() and pb_env.trace_id else ""
                    log_event("query_failed", tid_err, error=str(exc))
                    delivered = getattr(getattr(msg, "metadata", None), "num_delivered", 1)
                    if delivered >= 2:
                        if tid_err:
                            err_payload = json.dumps({"status": "error", "reply": f"agent-query failed: {exc}"}).encode("utf-8")
                            await results_kv.put(tid_err, err_payload)
                        await msg.term()
                    else:
                        await msg.nak(delay=2)
    finally:
        await nc.close()


if __name__ == "__main__":
    asyncio.run(run_service())
