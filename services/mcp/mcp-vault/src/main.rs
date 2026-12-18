use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::env;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tiny_http::{Header, Method, Response, Server};

#[derive(Deserialize)]
struct RpcRequest {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Serialize)]
struct VaultDoc {
    workspace_id: String,
    doc_id: String,
    title: String,
    content: String,
    tags: String,
    updated_at: String,
}

fn init_db(db_path: &str) -> Result<Connection, rusqlite::Error> {
    if let Some(parent) = Path::new(db_path).parent() {
        let _ = fs::create_dir_all(parent);
    }
    let conn = Connection::open(db_path)?;
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
        CREATE TABLE IF NOT EXISTS docs (
            workspace_id TEXT NOT NULL,
            doc_id       TEXT NOT NULL,
            title        TEXT NOT NULL,
            content      TEXT NOT NULL,
            tags         TEXT NOT NULL DEFAULT '',
            updated_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
            PRIMARY KEY (workspace_id, doc_id)
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts USING fts5(
            workspace_id UNINDEXED,
            doc_id UNINDEXED,
            title,
            content,
            tags,
            tokenize='porter unicode61'
        );
        CREATE TABLE IF NOT EXISTS doc_versions (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            workspace_id TEXT NOT NULL,
            doc_id      TEXT NOT NULL,
            title       TEXT NOT NULL,
            content     TEXT NOT NULL,
            tags        TEXT NOT NULL DEFAULT '',
            archived_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS sessions (
            session_id    TEXT PRIMARY KEY,
            workspace_id  TEXT NOT NULL,
            channel       TEXT NOT NULL DEFAULT 'cli',
            title         TEXT NOT NULL,
            messages_json TEXT NOT NULL,
            updated_at    TEXT NOT NULL
        );
        ",
    )?;
    seed_system_strategies(&conn)?;
    Ok(conn)
}

fn seed_system_strategies(conn: &Connection) -> Result<(), rusqlite::Error> {
    let strategies = [
        (
            "strategy-pitch",
            "Client Pitch Strategy",
            "- Run worker-netsec on target URL.\n- Fetch personal:pricing-tiers and personal:audit-checklist.\n- Synthesize prioritized ROI pitch: critical issues, quick wins, recommended tier.\n- Output concise sections ready for worker-artifact PDF.",
        ),
        (
            "strategy-gap-brief",
            "SEO/AEO Gap Brief Strategy",
            "- Run agent-query on topic and competitors.\n- Load active workspace _project manifest.\n- Identify content gaps, high-intent queries, and AEO answer blocks.\n- Output structured brief with H2/H3 outline and target keywords.",
        ),
        (
            "strategy-doc-triage",
            "Document Triage Strategy",
            "- Extract text via worker-docs (pdftotext).\n- Extract: deliverables, hard deadlines, payment terms, and red flags.\n- Keep summary scannable with bulleted action items.",
        ),
        (
            "strategy-data-health",
            "Data Health Strategy",
            "- Profile dataset via worker-data (row count, nulls, outliers, margins).\n- Highlight top 3 anomalies and revenue/cost drivers.\n- Provide exact SQL or DuckDB follow-up queries if needed.",
        ),
        (
            "strategy-triage",
            "Service Triage Strategy",
            "- Check sys_status and sys_logs (<=100 lines) via mcp-dev.\n- Identify root cause from error trace or OOM/port conflict.\n- Provide exact systemd/CLI fix command.",
        ),
    ];
    for (doc_id, title, content) in strategies {
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO docs (workspace_id, doc_id, title, content, tags, updated_at)
             VALUES ('system', ?1, ?2, ?3, 'strategy', strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))",
            params![doc_id, title, content],
        )?;
        if inserted > 0 {
            conn.execute(
                "INSERT INTO docs_fts (workspace_id, doc_id, title, content, tags)
                 VALUES ('system', ?1, ?2, ?3, 'strategy')",
                params![doc_id, title, content],
            )?;
        }
    }
    Ok(())
}

fn parse_ref<'a>(default_ws: &'a str, raw_ref: &'a str) -> (&'a str, &'a str) {
    if let Some((ws, doc)) = raw_ref.split_once(':') {
        if !ws.is_empty() && !doc.is_empty() {
            return (ws, doc);
        }
    }
    (default_ws, raw_ref)
}

fn archive_doc_version(conn: &Connection, workspace_id: &str, doc_id: &str) -> Result<(), String> {
    conn.execute(
        "INSERT INTO doc_versions (workspace_id, doc_id, title, content, tags, archived_at)
         SELECT workspace_id, doc_id, title, content, tags, updated_at
         FROM docs WHERE workspace_id = ?1 AND doc_id = ?2",
        params![workspace_id, doc_id],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

fn sanitize_fts_query(q: &str) -> String {
    q.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|w| !w.is_empty())
        .map(|w| format!("\"{}\"*", w))
        .collect::<Vec<_>>()
        .join(" ")
}

fn handle_tool_call(conn: &Connection, name: &str, args: &Value) -> Result<Value, String> {
    match name {
        "vault_upsert" => {
            let default_ws = args["workspace_id"].as_str().unwrap_or("personal");
            let raw_doc_id = args["doc_id"]
                .as_str()
                .ok_or_else(|| "missing doc_id".to_string())?;
            let (workspace_id, doc_id) = parse_ref(default_ws, raw_doc_id);
            let title = args["title"].as_str().unwrap_or("");
            let content = args["content"]
                .as_str()
                .ok_or_else(|| "missing content".to_string())?;
            let tags = args["tags"].as_str().unwrap_or("");

            archive_doc_version(conn, workspace_id, doc_id)?;

            conn.execute(
                "INSERT INTO docs (workspace_id, doc_id, title, content, tags, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                 ON CONFLICT(workspace_id, doc_id) DO UPDATE SET
                   title = excluded.title,
                   content = excluded.content,
                   tags = excluded.tags,
                   updated_at = excluded.updated_at",
                params![workspace_id, doc_id, title, content, tags],
            )
            .map_err(|e| e.to_string())?;

            conn.execute(
                "DELETE FROM docs_fts WHERE workspace_id = ?1 AND doc_id = ?2",
                params![workspace_id, doc_id],
            )
            .map_err(|e| e.to_string())?;

            conn.execute(
                "INSERT INTO docs_fts (workspace_id, doc_id, title, content, tags)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![workspace_id, doc_id, title, content, tags],
            )
            .map_err(|e| e.to_string())?;

            Ok(json!({
                "status": "ok",
                "workspace_id": workspace_id,
                "doc_id": doc_id
            }))
        }
        "vault_search" => {
            let workspace_id = args["workspace_id"].as_str().unwrap_or("personal");
            let raw_query = args["query"]
                .as_str()
                .ok_or_else(|| "missing query".to_string())?;
            let tag = args["tag"].as_str().unwrap_or("");
            let limit = args["limit"].as_i64().unwrap_or(10).clamp(1, 50);
            let fts_query = sanitize_fts_query(raw_query);

            let mut results: Vec<Value> = Vec::new();
            if !fts_query.is_empty() {
                let mut stmt = conn
                    .prepare(
                        "SELECT d.workspace_id, d.doc_id, d.title, d.content, d.tags, d.updated_at, bm25(docs_fts) AS rank
                         FROM docs_fts
                         JOIN docs d ON d.workspace_id = docs_fts.workspace_id AND d.doc_id = docs_fts.doc_id
                         WHERE (?1 = 'all' OR docs_fts.workspace_id = ?1)
                           AND (?2 = '' OR instr(',' || d.tags || ',', ',' || ?2 || ',') > 0 OR d.tags = ?2)
                           AND docs_fts MATCH ?3
                         ORDER BY rank
                         LIMIT ?4",
                    )
                    .map_err(|e| e.to_string())?;

                let rows = stmt
                    .query_map(params![workspace_id, tag, fts_query, limit], |row| {
                        Ok(json!({
                            "workspace_id": row.get::<_, String>(0)?,
                            "doc_id": row.get::<_, String>(1)?,
                            "title": row.get::<_, String>(2)?,
                            "content": row.get::<_, String>(3)?,
                            "tags": row.get::<_, String>(4)?,
                            "updated_at": row.get::<_, String>(5)?,
                            "rank": row.get::<_, f64>(6)?,
                        }))
                    })
                    .map_err(|e| e.to_string())?;

                for r in rows {
                    if let Ok(item) = r {
                        results.push(item);
                    }
                }
            }
            Ok(json!({ "workspace_id": workspace_id, "results": results }))
        }
        "vault_get" => {
            let default_ws = args["workspace_id"].as_str().unwrap_or("personal");
            let raw_doc_id = args["doc_id"]
                .as_str()
                .ok_or_else(|| "missing doc_id".to_string())?;
            let (workspace_id, doc_id) = parse_ref(default_ws, raw_doc_id);

            let mut stmt = conn
                .prepare(
                    "SELECT workspace_id, doc_id, title, content, tags, updated_at
                     FROM docs WHERE workspace_id = ?1 AND doc_id = ?2",
                )
                .map_err(|e| e.to_string())?;

            let doc = stmt
                .query_row(params![workspace_id, doc_id], |row| {
                    Ok(VaultDoc {
                        workspace_id: row.get(0)?,
                        doc_id: row.get(1)?,
                        title: row.get(2)?,
                        content: row.get(3)?,
                        tags: row.get(4)?,
                        updated_at: row.get(5)?,
                    })
                })
                .map_err(|e| e.to_string())?;

            serde_json::to_value(doc).map_err(|e| e.to_string())
        }
        "vault_list" => {
            let workspace_id = args["workspace_id"].as_str().unwrap_or("personal");
            let tag = args["tag"].as_str().unwrap_or("");
            let limit = args["limit"].as_i64().unwrap_or(50).clamp(1, 200);

            let mut stmt = conn
                .prepare(
                    "SELECT workspace_id, doc_id, title, tags, updated_at
                     FROM docs
                     WHERE (?1 = 'all' OR workspace_id = ?1)
                       AND (?2 = '' OR instr(',' || tags || ',', ',' || ?2 || ',') > 0 OR tags = ?2)
                     ORDER BY updated_at DESC
                     LIMIT ?3",
                )
                .map_err(|e| e.to_string())?;

            let rows = stmt
                .query_map(params![workspace_id, tag, limit], |row| {
                    Ok(json!({
                        "workspace_id": row.get::<_, String>(0)?,
                        "doc_id": row.get::<_, String>(1)?,
                        "title": row.get::<_, String>(2)?,
                        "tags": row.get::<_, String>(3)?,
                        "updated_at": row.get::<_, String>(4)?,
                    }))
                })
                .map_err(|e| e.to_string())?;

            let mut docs = Vec::new();
            for r in rows {
                if let Ok(item) = r {
                    docs.push(item);
                }
            }
            Ok(json!({ "workspace_id": workspace_id, "docs": docs }))
        }
        "vault_get_many" => {
            let default_ws = args["workspace_id"].as_str().unwrap_or("personal");
            let refs: Vec<String> = if let Some(arr) = args["refs"].as_array() {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.trim().to_string()))
                    .filter(|s| !s.is_empty())
                    .collect()
            } else if let Some(s) = args["refs"].as_str() {
                s.split(',')
                    .map(|p| p.trim().to_string())
                    .filter(|p| !p.is_empty())
                    .collect()
            } else {
                return Err("missing refs".to_string());
            };

            let mut docs = Vec::new();
            let mut stmt = conn
                .prepare(
                    "SELECT workspace_id, doc_id, title, content, tags, updated_at
                     FROM docs WHERE workspace_id = ?1 AND doc_id = ?2",
                )
                .map_err(|e| e.to_string())?;

            for r in &refs {
                let (ws, doc_id) = parse_ref(default_ws, r);
                if let Ok(doc) = stmt.query_row(params![ws, doc_id], |row| {
                    Ok(VaultDoc {
                        workspace_id: row.get(0)?,
                        doc_id: row.get(1)?,
                        title: row.get(2)?,
                        content: row.get(3)?,
                        tags: row.get(4)?,
                        updated_at: row.get(5)?,
                    })
                }) {
                    if let Ok(v) = serde_json::to_value(doc) {
                        docs.push(v);
                    }
                }
            }
            Ok(json!({ "docs": docs }))
        }
        "vault_delete" => {
            let default_ws = args["workspace_id"].as_str().unwrap_or("personal");
            let raw_doc_id = args["doc_id"]
                .as_str()
                .ok_or_else(|| "missing doc_id".to_string())?;
            let (workspace_id, doc_id) = parse_ref(default_ws, raw_doc_id);

            let deleted = conn
                .execute(
                    "DELETE FROM docs WHERE workspace_id = ?1 AND doc_id = ?2",
                    params![workspace_id, doc_id],
                )
                .map_err(|e| e.to_string())?;
            conn.execute(
                "DELETE FROM docs_fts WHERE workspace_id = ?1 AND doc_id = ?2",
                params![workspace_id, doc_id],
            )
            .map_err(|e| e.to_string())?;

            Ok(json!({
                "status": if deleted > 0 { "deleted" } else { "not_found" },
                "workspace_id": workspace_id,
                "doc_id": doc_id
            }))
        }
        "vault_promote" => {
            let default_ws = args["workspace_id"].as_str().unwrap_or("personal");
            let raw_doc_id = args["doc_id"]
                .as_str()
                .ok_or_else(|| "missing doc_id".to_string())?;
            let (workspace_id, doc_id) = parse_ref(default_ws, raw_doc_id);

            archive_doc_version(conn, workspace_id, doc_id)?;

            let updated = conn
                .execute(
                    "UPDATE docs SET tags = 'strategy', updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                     WHERE workspace_id = ?1 AND doc_id = ?2",
                    params![workspace_id, doc_id],
                )
                .map_err(|e| e.to_string())?;
            if updated == 0 {
                return Err(format!("not found: {}:{}", workspace_id, doc_id));
            }
            conn.execute(
                "UPDATE docs_fts SET tags = 'strategy' WHERE workspace_id = ?1 AND doc_id = ?2",
                params![workspace_id, doc_id],
            )
            .map_err(|e| e.to_string())?;

            Ok(json!({
                "status": "promoted",
                "workspace_id": workspace_id,
                "doc_id": doc_id,
                "tags": "strategy"
            }))
        }
        "vault_history" => {
            let default_ws = args["workspace_id"].as_str().unwrap_or("personal");
            let raw_doc_id = args["doc_id"]
                .as_str()
                .ok_or_else(|| "missing doc_id".to_string())?;
            let (workspace_id, doc_id) = parse_ref(default_ws, raw_doc_id);
            let limit = args["limit"].as_i64().unwrap_or(10).clamp(1, 50);

            let mut stmt = conn
                .prepare(
                    "SELECT id, title, content, tags, archived_at
                     FROM doc_versions
                     WHERE workspace_id = ?1 AND doc_id = ?2
                     ORDER BY id DESC
                     LIMIT ?3",
                )
                .map_err(|e| e.to_string())?;

            let rows = stmt
                .query_map(params![workspace_id, doc_id, limit], |row| {
                    Ok(json!({
                        "version_id": row.get::<_, i64>(0)?,
                        "title": row.get::<_, String>(1)?,
                        "content": row.get::<_, String>(2)?,
                        "tags": row.get::<_, String>(3)?,
                        "archived_at": row.get::<_, String>(4)?,
                    }))
                })
                .map_err(|e| e.to_string())?;

            let mut versions = Vec::new();
            for r in rows {
                if let Ok(item) = r {
                    versions.push(item);
                }
            }
            Ok(json!({
                "workspace_id": workspace_id,
                "doc_id": doc_id,
                "versions": versions
            }))
        }
        "session_save" => {
            let session_id = args["session_id"]
                .as_str()
                .ok_or_else(|| "missing session_id".to_string())?;
            let workspace_id = args["workspace_id"].as_str().unwrap_or("personal");
            let channel = args["channel"].as_str().unwrap_or("cli");
            let title = args["title"].as_str().unwrap_or("");
            let messages_json = args["messages_json"]
                .as_str()
                .ok_or_else(|| "missing messages_json".to_string())?;

            conn.execute(
                "INSERT INTO sessions (session_id, workspace_id, channel, title, messages_json, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                 ON CONFLICT(session_id) DO UPDATE SET
                   workspace_id = excluded.workspace_id,
                   channel = excluded.channel,
                   title = excluded.title,
                   messages_json = excluded.messages_json,
                   updated_at = excluded.updated_at",
                params![session_id, workspace_id, channel, title, messages_json],
            )
            .map_err(|e| e.to_string())?;

            Ok(json!({
                "status": "ok",
                "session_id": session_id,
                "channel": channel
            }))
        }
        "session_list" => {
            let workspace_id = args["workspace_id"].as_str().unwrap_or("personal");
            let channel = args["channel"].as_str().unwrap_or("cli");
            let limit = args["limit"].as_i64().unwrap_or(20).clamp(1, 100);

            let mut stmt = conn
                .prepare(
                    "SELECT session_id, workspace_id, channel, title, updated_at
                     FROM sessions
                     WHERE (?1 = 'all' OR workspace_id = ?1)
                       AND (?2 = 'all' OR channel = ?2)
                     ORDER BY updated_at DESC
                     LIMIT ?3",
                )
                .map_err(|e| e.to_string())?;

            let rows = stmt
                .query_map(params![workspace_id, channel, limit], |row| {
                    Ok(json!({
                        "session_id": row.get::<_, String>(0)?,
                        "workspace_id": row.get::<_, String>(1)?,
                        "channel": row.get::<_, String>(2)?,
                        "title": row.get::<_, String>(3)?,
                        "updated_at": row.get::<_, String>(4)?,
                    }))
                })
                .map_err(|e| e.to_string())?;

            let mut sessions = Vec::new();
            for r in rows {
                if let Ok(item) = r {
                    sessions.push(item);
                }
            }
            Ok(json!({ "sessions": sessions }))
        }
        "session_get" => {
            let session_id = args["session_id"]
                .as_str()
                .ok_or_else(|| "missing session_id".to_string())?;

            let mut stmt = conn
                .prepare(
                    "SELECT session_id, workspace_id, channel, title, messages_json, updated_at
                     FROM sessions WHERE session_id = ?1",
                )
                .map_err(|e| e.to_string())?;

            let sess = stmt
                .query_row(params![session_id], |row| {
                    Ok(json!({
                        "session_id": row.get::<_, String>(0)?,
                        "workspace_id": row.get::<_, String>(1)?,
                        "channel": row.get::<_, String>(2)?,
                        "title": row.get::<_, String>(3)?,
                        "messages_json": row.get::<_, String>(4)?,
                        "updated_at": row.get::<_, String>(5)?,
                    }))
                })
                .map_err(|e| e.to_string())?;

            Ok(sess)
        }
        _ => Err(format!("unknown tool: {}", name)),
    }
}

fn handle_rpc(conn: &Arc<Mutex<Connection>>, req: RpcRequest) -> Value {
    let id = req.id.unwrap_or(Value::Null);
    match req.method.as_str() {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": { "name": "mcp-vault", "version": "0.1.0" },
                "capabilities": { "tools": {} }
            }
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [
                    {
                        "name": "vault_upsert",
                        "description": "Insert or update a document in SQLite FTS5 vault",
                        "inputSchema": {
                            "type": "object",
                            "required": ["doc_id", "content"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "doc_id": { "type": "string" },
                                "title": { "type": "string" },
                                "content": { "type": "string" },
                                "tags": { "type": "string" }
                            }
                        }
                    },
                    {
                        "name": "vault_search",
                        "description": "Full-text BM25 search over workspace documents",
                        "inputSchema": {
                            "type": "object",
                            "required": ["query"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "query": { "type": "string" },
                                "tag": { "type": "string" },
                                "limit": { "type": "integer" }
                            }
                        }
                    },
                    {
                        "name": "vault_get",
                        "description": "Fetch a single document by workspace_id and doc_id (or workspace:doc_id ref)",
                        "inputSchema": {
                            "type": "object",
                            "required": ["doc_id"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "doc_id": { "type": "string" }
                            }
                        }
                    },
                    {
                        "name": "vault_list",
                        "description": "List documents in a workspace (or 'all') with optional tag filter",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "tag": { "type": "string" },
                                "limit": { "type": "integer" }
                            }
                        }
                    },
                    {
                        "name": "vault_get_many",
                        "description": "Fetch multiple documents by workspace:doc_id references",
                        "inputSchema": {
                            "type": "object",
                            "required": ["refs"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "refs": {}
                            }
                        }
                    },
                    {
                        "name": "vault_delete",
                        "description": "Delete a document from docs and FTS5 index",
                        "inputSchema": {
                            "type": "object",
                            "required": ["doc_id"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "doc_id": { "type": "string" }
                            }
                        }
                    },
                    {
                        "name": "vault_promote",
                        "description": "Promote a draft document to active strategy",
                        "inputSchema": {
                            "type": "object",
                            "required": ["doc_id"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "doc_id": { "type": "string" }
                            }
                        }
                    },
                    {
                        "name": "vault_history",
                        "description": "List archived versions of a document",
                        "inputSchema": {
                            "type": "object",
                            "required": ["doc_id"],
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "doc_id": { "type": "string" },
                                "limit": { "type": "integer" }
                            }
                        }
                    },
                    {
                        "name": "session_save",
                        "description": "Upsert a channel-isolated chat session",
                        "inputSchema": {
                            "type": "object",
                            "required": ["session_id", "messages_json"],
                            "properties": {
                                "session_id": { "type": "string" },
                                "workspace_id": { "type": "string" },
                                "channel": { "type": "string" },
                                "title": { "type": "string" },
                                "messages_json": { "type": "string" }
                            }
                        }
                    },
                    {
                        "name": "session_list",
                        "description": "List recent chat sessions filtered by workspace_id and channel",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "workspace_id": { "type": "string" },
                                "channel": { "type": "string" },
                                "limit": { "type": "integer" }
                            }
                        }
                    },
                    {
                        "name": "session_get",
                        "description": "Fetch a full chat session by session_id",
                        "inputSchema": {
                            "type": "object",
                            "required": ["session_id"],
                            "properties": {
                                "session_id": { "type": "string" }
                            }
                        }
                    }
                ]
            }
        }),
        "tools/call" => {
            let name = req.params["name"].as_str().unwrap_or("");
            let args = &req.params["arguments"];
            let guard = match conn.lock() {
                Ok(g) => g,
                Err(e) => {
                    return json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32000, "message": format!("database lock poisoned: {}", e) }
                    });
                }
            };
            match handle_tool_call(&guard, name, args) {
                Ok(val) => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": val.to_string() }]
                    }
                }),
                Err(err) => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32000, "message": err }
                }),
            }
        }
        _ => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("method not found: {}", req.method) }
        }),
    }
}

fn json_response(status: u16, body: String) -> Response<std::io::Cursor<Vec<u8>>> {
    let resp = Response::from_string(body).with_status_code(status);
    if let Ok(header) = Header::from_bytes("Content-Type", "application/json") {
        return resp.with_header(header);
    }
    resp
}

fn main() {
    let host = env::var("BIND_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = env::var("VAULT_PORT").unwrap_or_else(|_| "8092".to_string());
    let db_path = env::var("VAULT_DB_PATH").unwrap_or_else(|_| "/var/lib/ecosystem/vault.db".to_string());
    let bind_addr = format!("{}:{}", host, port);

    let conn = init_db(&db_path).expect("failed to initialize SQLite FTS5 vault");
    let shared_conn = Arc::new(Mutex::new(conn));

    let server = Server::http(&bind_addr).expect("failed to bind mcp-vault HTTP server");
    eprintln!("mcp-vault listening on http://{} (db: {})", bind_addr, db_path);

    for mut request in server.incoming_requests() {
        let url = request.url().to_string();
        let method = request.method().clone();

        if method == Method::Get && url == "/health" {
            let _ = request.respond(json_response(
                200,
                json!({"status": "ok", "service": "mcp-vault"}).to_string(),
            ));
            continue;
        }

        if method == Method::Post && (url == "/mcp" || url == "/") {
            let mut body = String::new();
            if std::io::Read::read_to_string(
                &mut std::io::Read::take(request.as_reader(), 16 * 1024 * 1024),
                &mut body,
            )
            .is_err()
            {
                let _ = request.respond(json_response(400, json!({"error": "bad body"}).to_string()));
                continue;
            }
            match serde_json::from_str::<RpcRequest>(&body) {
                Ok(rpc) => {
                    let resp = handle_rpc(&shared_conn, rpc);
                    let _ = request.respond(json_response(200, resp.to_string()));
                }
                Err(e) => {
                    let _ = request.respond(json_response(
                        400,
                        json!({"jsonrpc": "2.0", "error": {"code": -32700, "message": e.to_string()}}).to_string(),
                    ));
                }
            }
            continue;
        }

        let _ = request.respond(json_response(404, json!({"error": "not found"}).to_string()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_fts_query_splits_dots_and_hyphens() {
        assert_eq!(sanitize_fts_query("mshelp.us"), "\"mshelp\"* \"us\"*");
        assert_eq!(sanitize_fts_query("site-audit:mshelp-us"), "\"site\"* \"audit\"* \"mshelp\"* \"us\"*");
        assert_eq!(sanitize_fts_query("  NATS   JetStream "), "\"NATS\"* \"JetStream\"*");
    }
}
