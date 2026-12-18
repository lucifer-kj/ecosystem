import json
import pytest

from main import ContextEnvelope, QueryRequest, deduplicate_results, process_query


@pytest.mark.asyncio
async def test_simple_query_hits_mcp_vault_directly():
    vault_calls: list[tuple[ContextEnvelope, str]] = []
    browser_calls: list[str] = []

    async def mock_llm(tier: str, messages: list[dict[str, str]]) -> str:
        assert tier == "fast"
        return json.dumps({"complexity": "simple", "sub_queries": []})

    async def mock_vault(env: ContextEnvelope, q: str) -> dict:
        vault_calls.append((env, q))
        return {"workspace_id": env.workspace_id, "results": [{"doc_id": "d1"}]}

    async def mock_browser(env: ContextEnvelope, sq: str) -> list[dict]:
        browser_calls.append(sq)
        return []

    req = QueryRequest(
        trace_id="11111111-1111-4111-8111-111111111111",
        workspace_id="client_a",
        query="What is our deployment port?",
    )
    out = await process_query(req, llm_call=mock_llm, vault_search=mock_vault, browser_search=mock_browser)

    assert out["mode"] == "simple"
    assert len(vault_calls) == 1
    assert vault_calls[0][0].workspace_id == "client_a"
    assert len(browser_calls) == 0


@pytest.mark.asyncio
async def test_complex_query_fans_out_dedupes_and_synthesizes_deep():
    llm_tiers: list[str] = []
    seen_envelopes: list[ContextEnvelope] = []

    async def mock_llm(tier: str, messages: list[dict[str, str]]) -> str:
        llm_tiers.append(tier)
        if tier == "fast":
            return json.dumps({
                "complexity": "complex",
                "sub_queries": ["q1", "q2", "q3", "q4"],
            })
        assert tier == "deep"
        return "Synthesized deep answer."

    async def mock_vault(env: ContextEnvelope, q: str) -> dict:
        raise AssertionError("vault should not be called on complex path")

    async def mock_browser(env: ContextEnvelope, sq: str) -> list[dict]:
        seen_envelopes.append(env)
        # Include a duplicate URL across sub-queries to test deduplication
        return [
            {"url": "https://example.com/shared", "title": "Shared"},
            {"url": f"https://example.com/{sq}", "title": f"Unique {sq}"},
        ]

    req = QueryRequest(
        trace_id="22222222-2222-4222-8222-222222222222",
        workspace_id="personal",
        auth_scope="read_only",
        query="Compare SQLite WAL and DuckDB for embedded analytics",
    )
    out = await process_query(req, llm_call=mock_llm, vault_search=mock_vault, browser_search=mock_browser)

    assert out["mode"] == "complex"
    assert llm_tiers == ["fast", "deep"]
    assert len(out["sub_queries"]) == 4
    assert len(seen_envelopes) == 4
    assert all(e.trace_id == "22222222-2222-4222-8222-222222222222" for e in seen_envelopes)
    assert out["source_count"] == 5  # 1 shared + 4 unique
    assert out["answer"] == "Synthesized deep answer."


def test_deduplicate_results():
    batches = [
        [{"url": "https://a.com", "title": "A"}],
        [{"url": "https://a.com", "title": "A dup"}, {"url": "https://b.com", "title": "B"}],
    ]
    deduped = deduplicate_results(batches)
    assert len(deduped) == 2
