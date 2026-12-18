use ecosystem_proto::ecosystem::v1::{
    AuthScope as ProtoAuthScope, ContextEnvelope as ProtoContextEnvelope,
    SentinelAlertEvent as ProtoSentinelAlertEvent,
};
use prost::Message as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::process::Command;
use tokio::time;
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize)]
pub struct SentinelConfig {
    #[serde(default = "default_poll_interval")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_ssl_warn_days")]
    pub ssl_warn_days: i64,
    #[serde(default)]
    pub targets: Vec<TargetConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TargetConfig {
    pub name: String,
    #[serde(default = "default_workspace")]
    pub workspace_id: String,
    pub url: String,
    #[serde(default = "default_expected_status")]
    pub expected_status: u16,
    #[serde(default)]
    pub check_ssl: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbeFailure {
    pub target: String,
    pub workspace_id: String,
    pub url: String,
    pub status_code: Option<u16>,
    pub error: String,
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SentinelAlertEvent {
    pub trace_id: String,
    pub workspace_id: String,
    pub auth_scope: String,
    pub timestamp: String,
    pub service: String,
    pub target: String,
    pub url: String,
    pub status_code: Option<u16>,
    pub error: String,
    pub headers: HashMap<String, String>,
    pub summary: String,
}

fn default_poll_interval() -> u64 {
    300
}

fn default_ssl_warn_days() -> i64 {
    14
}

fn default_workspace() -> String {
    "personal".to_string()
}

fn default_expected_status() -> u16 {
    200
}

pub fn load_config(path: &str) -> Result<SentinelConfig, String> {
    let raw = fs::read_to_string(path).map_err(|e| format!("read config {}: {}", path, e))?;
    serde_json::from_str(&raw).map_err(|e| format!("parse config {}: {}", path, e))
}

fn iso8601_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format!("{}Z", secs)
}

fn extract_host(url: &str) -> Option<&str> {
    let rest = url.strip_prefix("https://")?;
    let host_port = rest.split('/').next()?;
    Some(host_port.split(':').next().unwrap_or(host_port))
}

async fn check_ssl_cert(url: &str, warn_days: i64) -> Option<String> {
    let host = extract_host(url)?;
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "echo | openssl s_client -servername {h} -connect {h}:443 2>/dev/null | openssl x509 -noout -checkend {secs}",
            h = host,
            secs = warn_days.max(1) * 86400
        ))
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return Some(format!(
            "SSL certificate for {} expires within {} days or is invalid",
            host, warn_days
        ));
    }
    None
}

pub async fn probe_target(
    client: &reqwest::Client,
    target: &TargetConfig,
    ssl_warn_days: i64,
) -> Option<ProbeFailure> {
    match client.get(&target.url).send().await {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let mut headers = HashMap::new();
            for (k, v) in resp.headers() {
                if let Ok(val) = v.to_str() {
                    headers.insert(k.to_string(), val.to_string());
                }
            }
            if status != target.expected_status {
                return Some(ProbeFailure {
                    target: target.name.clone(),
                    workspace_id: target.workspace_id.clone(),
                    url: target.url.clone(),
                    status_code: Some(status),
                    error: format!("expected HTTP {}, got {}", target.expected_status, status),
                    headers,
                });
            }
            if target.check_ssl && target.url.starts_with("https://") {
                if let Some(ssl_err) = check_ssl_cert(&target.url, ssl_warn_days).await {
                    return Some(ProbeFailure {
                        target: target.name.clone(),
                        workspace_id: target.workspace_id.clone(),
                        url: target.url.clone(),
                        status_code: Some(status),
                        error: ssl_err,
                        headers,
                    });
                }
            }
            None
        }
        Err(e) => Some(ProbeFailure {
            target: target.name.clone(),
            workspace_id: target.workspace_id.clone(),
            url: target.url.clone(),
            status_code: None,
            error: e.to_string(),
            headers: HashMap::new(),
        }),
    }
}

pub async fn summarize_failure(
    client: &reqwest::Client,
    gateway_url: &str,
    failure: &ProbeFailure,
) -> String {
    let prompt = format!(
        "Summarize this uptime/SSL alert in 2 concise sentences for an operator:\nTarget: {}\nURL: {}\nStatus: {:?}\nError: {}\nHeaders: {}",
        failure.target,
        failure.url,
        failure.status_code,
        failure.error,
        serde_json::to_string(&failure.headers).unwrap_or_default()
    );
    let body = json!({
        "tier": "fast",
        "messages": [
            { "role": "system", "content": "You are an SRE alert summarizer. Be concise and factual." },
            { "role": "user", "content": prompt }
        ]
    });

    match client.post(gateway_url).json(&body).send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(parsed) = resp.json::<Value>().await {
                if let Some(content) = parsed["choices"][0]["message"]["content"].as_str() {
                    return content.trim().to_string();
                }
            }
        }
        Ok(resp) => {
            eprintln!("llm-gateway returned status {}", resp.status());
        }
        Err(e) => {
            eprintln!("llm-gateway request failed: {}", e);
        }
    }

    format!(
        "Alert for {} ({}): {}",
        failure.target, failure.url, failure.error
    )
}

pub fn build_alert_event(failure: ProbeFailure, summary: String) -> ProtoSentinelAlertEvent {
    ProtoSentinelAlertEvent {
        envelope: Some(ProtoContextEnvelope {
            trace_id: Uuid::new_v4().to_string(),
            workspace_id: failure.workspace_id,
            auth_scope: ProtoAuthScope::Standard as i32,
            idempotency_key: String::new(),
            timestamp: iso8601_now(),
            channel: String::new(),
            sender_id: String::new(),
            chat_id: String::new(),
            text: String::new(),
            tier: String::new(),
            approval_token: String::new(),
        }),
        service: "agent-sentinel".to_string(),
        target: failure.target,
        url: failure.url,
        status_code: failure.status_code.map(|s| s as i32).unwrap_or(0),
        error: failure.error,
        headers: failure.headers,
        summary,
    }
}

async fn connect_nats() -> Result<async_nats::Client, String> {
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let token = env::var("NATS_TOKEN").unwrap_or_default();
    let opts = if token.is_empty() {
        async_nats::ConnectOptions::new()
    } else {
        async_nats::ConnectOptions::with_token(token)
    };
    opts.connect(&url)
        .await
        .map_err(|e| format!("nats connect {}: {}", url, e))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let cfg_path = env::var("SENTINEL_CONFIG_PATH")
        .unwrap_or_else(|_| "/etc/ecosystem/sentinel_targets.json".to_string());
    let gateway_url = env::var("LLM_GATEWAY_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8090/v1/chat/completions".to_string());

    let cfg = load_config(&cfg_path).expect("failed to load sentinel config");
    let nats = connect_nats().await.expect("failed to connect to NATS");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .expect("failed to build HTTP client");

    let interval_secs = cfg.poll_interval_secs.max(10);
    eprintln!(
        "agent-sentinel started: {} targets, polling every {}s",
        cfg.targets.len(),
        interval_secs
    );

    let mut ticker = time::interval(Duration::from_secs(interval_secs));
    loop {
        ticker.tick().await;
        for target in &cfg.targets {
            if let Some(failure) = probe_target(&http, target, cfg.ssl_warn_days).await {
                let summary = summarize_failure(&http, &gateway_url, &failure).await;
                let alert = build_alert_event(failure, summary);
                let payload = alert.encode_to_vec();
                if let Err(e) = nats.publish("events.sentinel.alert", payload.into()).await {
                    eprintln!("failed to publish sentinel alert: {}", e);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_config_defaults() {
        let json = r#"{
            "targets": [
                { "name": "site-a", "url": "https://example.com/health" }
            ]
        }"#;
        let cfg: SentinelConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.poll_interval_secs, 300);
        assert_eq!(cfg.ssl_warn_days, 14);
        assert_eq!(cfg.targets[0].workspace_id, "personal");
        assert_eq!(cfg.targets[0].expected_status, 200);
    }

    #[test]
    fn test_build_alert_event_envelope_fields() {
        let failure = ProbeFailure {
            target: "client-api".to_string(),
            workspace_id: "client_a".to_string(),
            url: "https://api.example.com/health".to_string(),
            status_code: Some(503),
            error: "expected HTTP 200, got 503".to_string(),
            headers: HashMap::from([("server".to_string(), "nginx".to_string())]),
        };
        let ev = build_alert_event(failure, "API returned 503.".to_string());
        let encoded = ev.encode_to_vec();
        let decoded = ProtoSentinelAlertEvent::decode(encoded.as_slice()).unwrap();
        let env = decoded.envelope.unwrap();
        assert!(!env.trace_id.is_empty());
        assert_eq!(env.workspace_id, "client_a");
        assert_eq!(env.auth_scope, ProtoAuthScope::Standard as i32);
        assert_eq!(decoded.status_code, 503);
        assert_eq!(decoded.summary, "API returned 503.");
    }

    #[test]
    fn test_extract_host() {
        assert_eq!(extract_host("https://example.com:8443/health"), Some("example.com"));
        assert_eq!(extract_host("http://example.com/health"), None);
    }
}
