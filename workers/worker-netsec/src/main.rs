use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::env;
use std::io::{self, Read};
use std::time::Duration;

#[derive(Deserialize)]
struct JobInput {
    #[serde(default)]
    trace_id: String,
    url: String,
    #[serde(default = "default_pages")]
    pages: u32,
}

fn default_pages() -> u32 {
    5
}

#[derive(Serialize)]
struct JobOutput {
    status: String,
    worker: String,
    trace_id: String,
    url: String,
    audit: Value,
}

fn normalize_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("https://{}", trimmed)
    }
}

fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

fn main() {
    let mut buf = String::new();
    if let Err(e) = io::stdin().read_to_string(&mut buf) {
        eprintln!("failed to read stdin: {}", e);
        std::process::exit(1);
    }

    let input: JobInput = match serde_json::from_str(&buf) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("invalid job json: {}", e);
            std::process::exit(1);
        }
    };

    let target = normalize_url(&input.url);
    let pages = input.pages.clamp(1, 50);
    let base = env::var("SITE_AUDITOR_URL").unwrap_or_else(|_| "http://127.0.0.1:8889".to_string());
    let endpoint = format!(
        "{}/audit?url={}&pages={}",
        base.trim_end_matches('/'),
        url_encode(&target),
        pages
    );

    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(35))
        .build();

    let resp = match agent.get(&endpoint).call() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("site-auditor-api error: {}", e);
            std::process::exit(1);
        }
    };

    let body_str = match resp.into_string() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("failed reading audit response: {}", e);
            std::process::exit(1);
        }
    };

    let audit_val: Value = serde_json::from_str(&body_str).unwrap_or(Value::String(body_str));
    let out = JobOutput {
        status: "done".to_string(),
        worker: "worker-netsec".to_string(),
        trace_id: input.trace_id,
        url: target,
        audit: audit_val,
    };

    println!("{}", serde_json::to_string(&out).unwrap());
}
