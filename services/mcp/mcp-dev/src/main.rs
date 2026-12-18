use serde::Deserialize;
use serde_json::{json, Value};
use std::env;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};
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

fn is_valid_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 128
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '@'))
}

fn is_valid_unit(unit: &str) -> bool {
    !unit.is_empty()
        && unit.len() <= 128
        && unit
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '@' | ':'))
}

fn build_tail_logs_args(
    host: &str,
    source: &str,
    unit: &str,
    lines: i64,
) -> Result<Vec<String>, String> {
    if !is_valid_host(host) {
        return Err(format!("invalid host: {}", host));
    }
    if !is_valid_unit(unit) {
        return Err(format!("invalid unit: {}", unit));
    }
    let clamped = lines.clamp(1, 500).to_string();
    let mut args = vec![
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ConnectTimeout=5".to_string(),
        host.to_string(),
    ];
    match source {
        "journalctl" => {
            args.extend([
                "journalctl".to_string(),
                "-u".to_string(),
                unit.to_string(),
                "-n".to_string(),
                clamped,
                "--no-pager".to_string(),
            ]);
        }
        "pm2" => {
            args.extend([
                "pm2".to_string(),
                "logs".to_string(),
                unit.to_string(),
                "--lines".to_string(),
                clamped,
                "--nostream".to_string(),
            ]);
        }
        _ => return Err(format!("unsupported log source: {}", source)),
    }
    Ok(args)
}

fn resolve_check_command(check: &str) -> Result<(&'static str, Vec<&'static str>), String> {
    match check {
        "git_status" => Ok(("git", vec!["status", "--short"])),
        "go_vet" => Ok(("go", vec!["vet", "./..."])),
        "go_test" => Ok(("go", vec!["test", "./..."])),
        "cargo_check" => Ok(("cargo", vec!["check"])),
        "cargo_test" => Ok(("cargo", vec!["test"])),
        "ruff" => Ok(("ruff", vec!["check", "."])),
        "pytest" => Ok(("pytest", vec!["-q"])),
        _ => Err(format!("unsupported check: {}", check)),
    }
}

fn run_command(bin: &str, args: &[String], cwd: Option<&Path>) -> Result<Value, String> {
    let mut cmd = Command::new(bin);
    cmd.args(args);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    let output = cmd.output().map_err(|e| format!("{}: {}", bin, e))?;
    let exit_code = output.status.code().unwrap_or(-1);
    Ok(json!({
        "exit_code": exit_code,
        "passed": output.status.success(),
        "stdout": String::from_utf8_lossy(&output.stdout),
        "stderr": String::from_utf8_lossy(&output.stderr),
    }))
}

fn handle_git_prepush_check(args: &Value) -> Result<Value, String> {
    let default_repo = env::var("MCP_DEV_REPO_DIR").unwrap_or_else(|_| ".".to_string());
    let repo_path_str = args["repo_path"].as_str().unwrap_or(&default_repo);
    let repo_path = Path::new(repo_path_str);
    if !repo_path.is_dir() {
        return Err(format!("repo_path is not a directory: {}", repo_path_str));
    }

    let checks: Vec<String> = match args["checks"].as_array() {
        Some(arr) if !arr.is_empty() => arr
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect(),
        _ => {
            let mut auto = vec!["git_status".to_string()];
            if repo_path.join("Cargo.toml").exists() {
                auto.push("cargo_test".to_string());
            }
            if repo_path.join("go.work").exists() || repo_path.join("go.mod").exists() {
                auto.push("go_test".to_string());
            }
            auto
        }
    };

    let mut all_passed = true;
    let mut results = Vec::new();
    for check in &checks {
        let (bin, cmd_args) = resolve_check_command(check)?;
        let string_args: Vec<String> = cmd_args.into_iter().map(String::from).collect();
        let mut res = run_command(bin, &string_args, Some(repo_path))?;
        if !res["passed"].as_bool().unwrap_or(false) {
            all_passed = false;
        }
        res["check"] = json!(check);
        results.push(res);
    }

    Ok(json!({
        "repo_path": repo_path_str,
        "passed": all_passed,
        "results": results,
    }))
}

fn handle_tail_remote_logs(args: &Value) -> Result<Value, String> {
    let host = args["host"]
        .as_str()
        .ok_or_else(|| "missing host".to_string())?;
    let source = args["source"].as_str().unwrap_or("journalctl");
    let unit = args["unit"]
        .as_str()
        .ok_or_else(|| "missing unit".to_string())?;
    let lines = args["lines"].as_i64().unwrap_or(50);

    let ssh_args = build_tail_logs_args(host, source, unit, lines)?;
    let res = run_command("ssh", &ssh_args, None)?;
    Ok(json!({
        "host": host,
        "source": source,
        "unit": unit,
        "lines": lines.clamp(1, 500),
        "exit_code": res["exit_code"],
        "stdout": res["stdout"],
        "stderr": res["stderr"],
    }))
}

fn validate_http_url(url: &str) -> Result<(), String> {
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("url must start with http:// or https://".to_string());
    }
    Ok(())
}

fn handle_check_http_health(args: &Value) -> Result<Value, String> {
    let url = args["url"]
        .as_str()
        .ok_or_else(|| "missing url".to_string())?;
    validate_http_url(url)?;
    let timeout_secs = args["timeout_secs"].as_u64().unwrap_or(5).clamp(1, 30);

    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(timeout_secs))
        .build();

    let start = Instant::now();
    match agent.get(url).call() {
        Ok(resp) => {
            let status = resp.status();
            let body = resp.into_string().unwrap_or_default();
            let preview: String = body.chars().take(512).collect();
            Ok(json!({
                "url": url,
                "healthy": (200..400).contains(&status),
                "status_code": status,
                "latency_ms": start.elapsed().as_millis(),
                "body_preview": preview,
            }))
        }
        Err(ureq::Error::Status(status, resp)) => {
            let body = resp.into_string().unwrap_or_default();
            let preview: String = body.chars().take(512).collect();
            Ok(json!({
                "url": url,
                "healthy": false,
                "status_code": status,
                "latency_ms": start.elapsed().as_millis(),
                "body_preview": preview,
            }))
        }
        Err(e) => Ok(json!({
            "url": url,
            "healthy": false,
            "status_code": 0,
            "latency_ms": start.elapsed().as_millis(),
            "error": e.to_string(),
        })),
    }
}

fn handle_tool_call(name: &str, args: &Value) -> Result<Value, String> {
    match name {
        "git_prepush_check" => handle_git_prepush_check(args),
        "tail_remote_logs" => handle_tail_remote_logs(args),
        "check_http_health" => handle_check_http_health(args),
        "sys_status" => handle_sys_status(args),
        "sys_logs" => handle_sys_logs(args),
        "web_fetch_markdown" => handle_web_fetch_markdown(args),
        _ => Err(format!("unknown tool: {}", name)),
    }
}

fn handle_sys_status(_args: &Value) -> Result<Value, String> {
    let units = [
        "nats-server",
        "llm-gateway",
        "omni-ingress",
        "job-spawner",
        "mcp-vault",
        "mcp-dev",
        "mcp-comms",
        "agent-forger",
        "agent-query",
        "agent-sentinel",
    ];
    let mut statuses = Vec::new();
    for unit in units {
        let active = std::process::Command::new("systemctl")
            .args(["is-active", unit])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        let mem = std::process::Command::new("systemctl")
            .args(["show", unit, "--property=MemoryCurrent", "--value"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_else(|_| "0".to_string());
        statuses.push(json!({ "unit": unit, "active": active, "memory_current": mem }));
    }
    Ok(json!({ "units": statuses }))
}

fn handle_sys_logs(args: &Value) -> Result<Value, String> {
    let service = args["service"]
        .as_str()
        .ok_or_else(|| "missing service".to_string())?;
    if !is_valid_unit(service) {
        return Err("invalid unit name".to_string());
    }
    let lines = args["lines"].as_i64().unwrap_or(50).clamp(1, 100);
    let out = std::process::Command::new("journalctl")
        .args([
            "-u",
            service,
            "-n",
            &lines.to_string(),
            "--no-pager",
            "-o",
            "short-iso",
        ])
        .output()
        .map_err(|e| format!("journalctl failed: {}", e))?;
    Ok(json!({
        "service": service,
        "lines": lines,
        "logs": String::from_utf8_lossy(&out.stdout).to_string()
    }))
}

fn handle_web_fetch_markdown(args: &Value) -> Result<Value, String> {
    let url = args["url"]
        .as_str()
        .ok_or_else(|| "missing url".to_string())?;
    validate_http_url(url)?;
    let jina_url = format!("https://r.jina.ai/{}", url.trim());
    let out = std::process::Command::new("curl")
        .args(["-sSL", "--max-time", "10", &jina_url])
        .output()
        .map_err(|e| format!("fetch failed: {}", e))?;
    let mut text = String::from_utf8_lossy(&out.stdout).to_string();
    if text.trim().is_empty() {
        let direct = std::process::Command::new("curl")
            .args(["-sSL", "--max-time", "10", url.trim()])
            .output()
            .map_err(|e| format!("direct fetch failed: {}", e))?;
        text = String::from_utf8_lossy(&direct.stdout).to_string();
    }
    if text.len() > 12_000 {
        text.truncate(12_000);
    }
    Ok(json!({ "url": url, "markdown": text, "chars": text.len() }))
}

fn tools_list_result() -> Value {
    json!({
        "tools": [
            {
                "name": "git_prepush_check",
                "description": "Run read-only lint/test checks before a direct push",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "repo_path": { "type": "string" },
                        "checks": { "type": "array", "items": { "type": "string" } }
                    }
                }
            },
            {
                "name": "tail_remote_logs",
                "description": "Tail the last N lines of journalctl or PM2 logs over SSH/Tailscale",
                "inputSchema": {
                    "type": "object",
                    "required": ["host", "unit"],
                    "properties": {
                        "host": { "type": "string" },
                        "source": { "type": "string", "enum": ["journalctl", "pm2"] },
                        "unit": { "type": "string" },
                        "lines": { "type": "integer" }
                    }
                }
            },
            {
                "name": "check_http_health",
                "description": "Perform an HTTP/HTTPS health check and measure latency",
                "inputSchema": {
                    "type": "object",
                    "required": ["url"],
                    "properties": {
                        "url": { "type": "string" },
                        "timeout_secs": { "type": "integer" }
                    }
                }
            },
            {
                "name": "sys_status",
                "description": "Check systemd active state and memory usage across ecosystem units",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "sys_logs",
                "description": "Fetch journalctl logs for a systemd unit (capped at 100 lines)",
                "inputSchema": {
                    "type": "object",
                    "required": ["service"],
                    "properties": {
                        "service": { "type": "string" },
                        "lines": { "type": "integer" }
                    }
                }
            },
            {
                "name": "web_fetch_markdown",
                "description": "Fetch a web page as markdown (10s timeout, 12k char cap)",
                "inputSchema": {
                    "type": "object",
                    "required": ["url"],
                    "properties": {
                        "url": { "type": "string" }
                    }
                }
            }
        ]
    })
}

fn handle_rpc(req: RpcRequest) -> Value {
    let id = req.id.unwrap_or(Value::Null);
    match req.method.as_str() {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": { "name": "mcp-dev", "version": "0.1.0" },
                "capabilities": { "tools": {} }
            }
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": tools_list_result()
        }),
        "tools/call" => {
            let name = req.params["name"].as_str().unwrap_or("");
            let args = &req.params["arguments"];
            match handle_tool_call(name, args) {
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
    let port = env::var("MCP_DEV_PORT").unwrap_or_else(|_| "8094".to_string());
    let bind_addr = format!("{}:{}", host, port);

    let server = Server::http(&bind_addr).expect("failed to bind mcp-dev HTTP server");
    eprintln!("mcp-dev listening on http://{}", bind_addr);

    for mut request in server.incoming_requests() {
        let url = request.url().to_string();
        let method = request.method().clone();

        if method == Method::Get && url == "/health" {
            let _ = request.respond(json_response(
                200,
                json!({"status": "ok", "service": "mcp-dev"}).to_string(),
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
                    let resp = handle_rpc(rpc);
                    let _ = request.respond(json_response(200, resp.to_string()));
                }
                Err(e) => {
                    let _ = request.respond(json_response(
                        400,
                        json!({"jsonrpc": "2.0", "error": {"code": -32700, "message": e.to_string()}})
                            .to_string(),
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
    fn test_tools_list_contains_all_dev_tools() {
        let res = tools_list_result();
        let names: Vec<&str> = res["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert_eq!(
            names,
            vec![
                "git_prepush_check",
                "tail_remote_logs",
                "check_http_health",
                "sys_status",
                "sys_logs",
                "web_fetch_markdown"
            ]
        );
    }

    #[test]
    fn test_tail_logs_validation_and_args() {
        let args = build_tail_logs_args("ubuntu@100.64.0.10", "journalctl", "llm-gateway", 100)
            .expect("valid args");
        assert!(args.contains(&"journalctl".to_string()));
        assert!(args.contains(&"100".to_string()));

        let pm2_args =
            build_tail_logs_args("friday-server", "pm2", "api", 9999).expect("valid pm2 args");
        assert!(pm2_args.contains(&"pm2".to_string()));
        assert!(pm2_args.contains(&"500".to_string())); // clamped

        assert!(build_tail_logs_args("bad;rm -rf /", "journalctl", "app", 10).is_err());
        assert!(build_tail_logs_args("host", "journalctl", "bad unit", 10).is_err());
        assert!(build_tail_logs_args("host", "docker", "app", 10).is_err());
    }

    #[test]
    fn test_validate_http_url_and_check_whitelist() {
        assert!(validate_http_url("https://example.com/health").is_ok());
        assert!(validate_http_url("http://127.0.0.1:8090/health").is_ok());
        assert!(validate_http_url("file:///etc/passwd").is_err());

        assert!(resolve_check_command("cargo_test").is_ok());
        assert!(resolve_check_command("rm_rf").is_err());
    }
}
