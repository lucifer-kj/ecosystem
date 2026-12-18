# Ecosystem Architecture & Design Analysis

> **Purpose:** Complete architectural reference for `ecosystem`—a polyglot, local-first AI agent and automation spine engineered to run natively on a constrained **4GB RAM / 2 vCPU Ubuntu VPS** (`systemd` units, no Docker, no Postgres/Redis) while delivering fast interactive workflows to a Windows/Linux `ops` terminal and Telegram.

---

## 1. Design Philosophy, Constraints & Trade-Offs

### Hard Constraints
1. **4GB RAM Ceiling & Zero-Idle Heavy Workers:** Always-on daemons (Spine + MCP + `agent-sentinel`) must stay compact in memory. Heavy workloads (browser scraping, DuckDB analytics, PDF extraction, Typst PDF compilation) run as **0 MB idle** ephemeral subprocesses spawned by `job-spawner` via `systemd-run` with explicit `MemoryMax=` and hard timeouts.
2. **Zero Docker & Zero Shared Databases:** Every component runs natively under `systemd` and owns local embedded storage (SQLite WAL + FTS5, DuckDB). Eliminating containers and external database servers saves ~1–1.5 GB of baseline RAM and removes cross-service lock contention.
3. **Strict Language-by-Role Split:**
   - **Go (`1.24+`):** Network boundaries, HTTP/SSE proxies, NATS orchestration, `ops` CLI, and fast subprocess workers (`llm-gateway` uses Go stdlib only).
   - **Rust:** Always-on low-RAM MCP daemons (`mcp-vault`, `mcp-dev`), security/netsec scanner (`worker-netsec`), and sentinel watchdog (`agent-sentinel`).
   - **Python (`uv`, `3.12`):** LLM orchestration (`agent-forger`, `agent-query`, `agent-brief`, `agent-eval`) and data workers (`worker-browser`, `worker-data`).
4. **No Local LLM or Heavy Embedding Runtimes on VPS:** Inference routes externally via `llm-gateway` (Groq for `fast`, OpenRouter for `deep`) with caching, compaction, and EWMA health failover.
5. **No-Hallucination & Safe-Fallback Discipline:**
   - Plain English in `ops` **always** falls back to `RouteChat`—never guesses a worker.
   - Workflows run ground-truth workers (`worker-browser`, `worker-netsec`, `worker-data`, `worker-docs`) **before** LLM synthesis.
   - AI-generated strategies save as `tags="draft"` and never activate until explicitly promoted (`/vault promote <id>`).

---

## 2. Iterative System Layout (Visual Diagrams)

### A. 4-Layer Component Topology

```mermaid
flowchart TB
    subgraph L4["Layer 4: Interfaces & Access"]
        OPS["ops CLI / ops.exe (Go + Bubble Tea)"]
        TG["Telegram Bot"]
        TUN["Tailscale or SSH Tunnel (:8090-8094)"]
    end

    subgraph L1["Layer 1: Core Spine (Always-On Go)"]
        ING["omni-ingress (:8091)"]
        GW["llm-gateway (:8090, stdlib)"]
        NATS["nats-server (:4222 / :8222)"]
        SPAWN["job-spawner (:8093)"]
    end

    subgraph L2["Layer 2: MCP Hands (Always-On)"]
        VAULT["mcp-vault (:8092, Rust + SQLite FTS5)"]
        DEV["mcp-dev (:8094, sync Rust)"]
        COMMS["mcp-comms (:8095, Go)"]
    end

    subgraph L3A["Layer 3A: Brains (Python uv / Rust)"]
        FORGER["agent-forger (Python)"]
        QUERY["agent-query (Python)"]
        BRIEF["agent-brief (Python timer)"]
        EVAL["agent-eval (Python timer)"]
        SENT["agent-sentinel (Rust)"]
    end

    subgraph L3B["Layer 3B: Ephemeral Workers (0 MB Idle)"]
        WDOCS["worker-docs (Go + pdftotext)"]
        WART["worker-artifact (Go + typst)"]
        WDATA["worker-data (Python + DuckDB)"]
        WBROW["worker-browser (Python + SearXNG)"]
        WNET["worker-netsec (Rust)"]
        WPUB["worker-publish (Go)"]
        WAST["worker-ast (Go)"]
        WSBOX["worker-sandbox (Go)"]
        WSYNC["worker-sync (Go timer)"]
    end

    OPS --> TUN
    TUN --> GW
    TUN --> ING
    TUN --> VAULT
    TUN --> SPAWN
    TUN --> DEV
    TG --> ING
    ING --> NATS
    NATS --> FORGER
    NATS --> QUERY
    NATS --> SPAWN
    FORGER --> GW
    FORGER --> VAULT
    FORGER --> COMMS
    QUERY --> GW
    QUERY --> VAULT
    QUERY --> SPAWN
    SPAWN --> L3B
```

### B. End-to-End Request, Progress & Result Lifecycle

```mermaid
sequenceDiagram
    participant U as User (ops.exe)
    participant I as omni-ingress (:8091)
    participant N as NATS (Core + JetStream)
    participant Q as agent-query
    participant S as job-spawner (:8093)
    participant G as llm-gateway (:8090)

    U->>I: POST /ingest (target: agent-query, workspace, tier)
    I->>N: Publish Protobuf ContextEnvelope (jobs.dispatch.query)
    I-->>U: 200 OK {trace_id}

    loop Every 250-300ms (up to 120s)
        U->>I: GET /progress?trace_id=... & GET /result?trace_id=...
    end

    Q->>N: Core NATS events.progress.<trace_id> ("Classifying...")
    Q->>G: Fast tier complexity gate
    Q->>N: Core NATS events.progress.<trace_id> ("Fanning out N sub-queries...")
    par Sub-queries (10s msg.in_progress() heartbeat keeps NATS AckWait alive)
        Q->>S: POST /dispatch (worker-browser, trace_id-uuid)
        S-->>Q: Search results
    end
    Q->>N: Core NATS events.progress.<trace_id> ("Synthesizing grounded brief...")
    Q->>G: Deep tier synthesis (strict source-only grounding)
    Q->>N: Put JSON result in JetStream KV (results) + msg.ack()
    I-->>U: 200 OK {reply + ### Sources}
```

### C. Dual-Plane Messaging: JetStream vs. Core NATS

```mermaid
flowchart LR
    subgraph JS["NATS JetStream (Durable, Disk-Backed)"]
        JOBS["JOBS stream: jobs.dispatch.* / jobs.forger.* (30s dedup)"]
        EVENTS["EVENTS stream: events.> (7d retention)"]
        DLQ["DLQ stream: dlq.> (30d retention)"]
        KVS["KV Buckets: idempotency (24h) | approvals (15m) | results (1h)"]
    end

    subgraph CORE["Core NATS (Zero Disk I/O, Sub-ms)"]
        PROG["events.progress.<trace_id> (Live sub-step updates)"]
        REQ["RequestEphemeral() (Fast non-durable RPC)"]
    end
```

### D. Strategy Learning & Single-Use Approval State Machine

```mermaid
stateDiagram-v2
    [*] --> DraftStrategy: agent-eval triggers CompileSkillEvent
    DraftStrategy --> TelegramAlert: agent-forger publishes events.forger.draft
    DraftStrategy --> ActiveStrategy: User runs /vault promote or presses p in Ctrl+B
    ActiveStrategy --> ArchivedVersion: Overwritten by vault_upsert (saved to doc_versions)
    DraftStrategy --> ArchivedVersion: Overwritten before promotion

    [*] --> TokenMinted: Approval card [A] or /approve (15m TTL in approvals KV)
    TokenMinted --> BurnedOnFirstUse: mcp-comms Validate() calls kv.Delete()
    TokenMinted --> Expired: 15m TTL elapsed
```

---

## 3. Component & Port Reference

| Component | Path | Language | Port / Trigger | Key Responsibilities |
| :--- | :--- | :--- | :--- | :--- |
| `llm-gateway` | `services/spine/llm-gateway/` | Go (stdlib) | `:8090` | SSE pass-through (`http.Flusher`), 256-entry 15m SHA-256 cache (`cache.go`), tool masking & token budget trimmer (`compactor.go`), EWMA provider health scoreboard (`scoreboard.go`), `hop=llm` TTFB logs. |
| `omni-ingress` | `services/spine/omni-ingress/` | Go | `:8091` + TG poller | `/ingest` (routes `agent-forger` or `agent-query`), `/result`, `/progress` (`events.progress.*`), `/upload` (25 MB max), `/files`, `/published/` (PDF downloads), `/approve`, TG file drops & `tg:<chat_id>` isolation, `events.forger.draft` alerts. |
| `mcp-vault` | `services/mcp/mcp-vault/` | Rust (`rusqlite`) | `:8092` | SQLite WAL + FTS5 (`docs`, `doc_versions`, `sessions` isolated by `cli` vs `telegram`), `workspace:doc_id` refs, `_project` manifests, 5 seeded `system:strategy-*` cards, `vault_list/get_many/delete/promote/history`, `session_save/list/get`. |
| `job-spawner` | `services/spine/job-spawner/` | Go | `:8093` | Ephemeral worker supervisor (`systemd-run`, `MemoryMax`, timeouts, `max_concurrent=2`), `results` KV writer. |
| `mcp-dev` | `services/mcp/mcp-dev/` | Rust (sync) | `:8094` | `git_prepush_check`, `tail_remote_logs`, `check_http_health`, `sys_status`, `sys_logs` (100-line cap), `web_fetch_markdown` (10s timeout, 12k char cap). |
| `mcp-comms` | `services/mcp/mcp-comms/` | Go | `:8095` | External actions gated by `AUTH_SCOPE_ELEVATED` + single-use `approval_token` burned immediately in `MultiApprovalValidator.Validate`. |
| `ops` / `ops.exe` | `services/cli/ops/` | Go (`bubbletea`) | Terminal binary | Native-scroll Bubble Tea UI (`tui.go`), Ember Orange (`#D97757`) + Zinc theme (`ui.go`), deterministic `ClassifyInput` (`router.go`), `@ref(ws:doc)` & editor helpers (`drawers.go`), `workflows.json` v2.0 (`workflows.go`), conflict-free drawers (`Ctrl+K/B/O/U/G`). |
| `agent-forger` | `services/brains/agent-forger/` | Python (`uv`) | `jobs.dispatch.agent-forger` | Static system prompt (Clarity Gate + 5 Communication Modes), dynamic vault context in user message, `CompileSkillEvent` -> `<200`-word `system:draft-strategy-*` + `events.forger.draft`. |
| `agent-query` | `services/brains/agent-query/` | Python (`uv`) | `jobs.dispatch.query` | Complexity gate -> concurrent `worker-browser` fan-out -> grounded `deep` synthesis + `### Sources` -> `results` KV, `10s` `msg.in_progress()` heartbeat, `/var/lib/ecosystem/logs/agent-query.jsonl` telemetry. |
| `worker-docs` | `workers/worker-docs/` | Go | Ephemeral | HTML/Markdown + `.pdf` extraction via `pdftotext -layout` (15s timeout). |
| `worker-artifact` | `workers/worker-artifact/` | Go + `typst` | Ephemeral (`128M`, `30s`) | Compiles Markdown into branded `.pdf` artifacts in `/var/lib/ecosystem/published/`. |
| Other Workers | `workers/worker-{data,browser,netsec,publish,ast,sandbox,sync}/` | Go / Rust / Python | Ephemeral | DuckDB profiling, SearXNG search, site audits, report publishing, AST analysis, sandboxed checks, Rustic backups. |

---

## 4. Calibrated Timing & Loop Prevention

Every cross-service hop uses nested timeouts and explicit retry caps so slow deep-tier synthesis never triggers NATS redelivery storms or premature client timeouts:

| Hop | Timeout / Mechanism | Loop Guard |
| :--- | :--- | :--- |
| **`worker-browser` (`job-spawner`)** | `35s` worker limit; `38s` poll | Sub-trace IDs use `-` (`<trace_id>-<hex>`), avoiding `:` which is invalid in NATS KV keys. Failed sub-queries log to `agent-query.jsonl` and return `[]`. |
| **`agent-query` -> `llm-gateway`** | `20s` (`fast`) / `75s` (`deep`) | `10s` `msg.in_progress()` heartbeat prevents NATS `30s` `AckWait` redelivery; `num_delivered >= 2` writes error to `results` KV and calls `msg.term()`. |
| **`ops` -> `omni-ingress`** | `120s` poll deadline (`250ms` interval) | Polls `/progress` + `/result`, deduplicates repeated progress lines, and binds first `Ctrl+C` to `activeCancel()` (second `Ctrl+C` quits). |
| **`nats-server.conf`** | `max_memory_store: 32MB`, `max_file_store: 1GB`, `JOBS` dedup `30s` | Prevents swap thrashing while retaining enough file store for `JOBS` (`256M`) + `EVENTS` (`256M`) + `DLQ` (`128M`). |

---

## 5. Interactive CLI (`ops`) & Client Connectivity

- **Windows Launch Flow (`scripts/ecosystem-shell.ps1`):** Checks local ports or Tailscale (`100.74.76.71`), otherwise opens a hidden SSH tunnel forwarding `:8090`–`:8094` and `:8222`, then launches `bin\ops.exe`.
- **Deterministic Input Router (`router.go`):**
  1. Local file path (`.csv`/`.tsv`/`.parquet`/`.jsonl` -> `worker-data`, `.pdf` -> `worker-docs`, `.png`/`.jpg`/`.webp` -> multimodal `llm-gateway`) checked **before** `/` commands so Linux absolute paths work cleanly.
  2. `/` prefix -> slash command (`/fast`, `/deep`, `/workspace`, `/vault`, `/agent`, `/query`, `/limits`, `/gain`, `/clear`).
  3. `@<alias>` -> `workflows.json` v2.0 (`@audit`, `@pitch`, `@gap-brief`, `@doc-triage`, `@data-health`, `@combine`, `@research`, `@triage`, `@pdf`, `@publish`).
  4. Everything else -> `RouteChat` (live SSE streaming + `glamour` Markdown table rendering).
- **Conflict-Free Terminal Keybindings:**
  - `Ctrl+K` / `Alt+K` — Command & Workflow Palette (categorized + filterable).
  - `Ctrl+B` / `Alt+V` — Vault Browser (`Enter` view, `i` insert `@ref`, `p` promote draft, `d` delete).
  - `Ctrl+O` / `Alt+S` — Sessions Drawer (`Tab` toggles `cli` vs. `telegram`, `Enter` resume).
  - `Ctrl+U` / `Alt+F` — Uploaded Files Drawer (`Enter` attach path).
  - `Ctrl+G` / `Alt+T` / `Tab` — Toggle `fast` <-> `deep` tier.

---

## 6. Future Possibilities (Deferred Phase 5 Backlog)

These extensions fit cleanly into the existing spine without rewriting Phases 1–4, and are intentionally deferred until needed on the 4GB VPS:
1. **Multi-Turn Tool Loop in `agent-forger`:** Iterative tool calls with `context_guard.py` offloading large intermediate outputs to `/tmp/ecosystem-artifacts/`.
2. **`services/mcp/mcp-fs` (Rust, `MemoryMax=32M`):** Canonicalized path-jailed self-access file server (`fs_tree`, `fs_search`, `fs_read_lines`, `fs_diff`, `fs_patch`) gated by `AUTH_SCOPE_ELEVATED` + single-use `approval_token`.
3. **On-Demand Scale-Up Modules:** `semantic-router[fastembed]` (ONNX CPU intent gate if workflows exceed 15+), `mcp-db` read-only SQLite/DuckDB inspector, step-level replay in `job-spawner`, and `worker-data` batch LLM enrichment.
