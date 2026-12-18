use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum AuthScope {
    Unspecified = 0,
    ReadOnly = 1,
    Standard = 2,
    Elevated = 3,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ContextEnvelope {
    #[prost(string, tag = "1")]
    pub trace_id: String,
    #[prost(string, tag = "2")]
    pub workspace_id: String,
    #[prost(enumeration = "AuthScope", tag = "3")]
    pub auth_scope: i32,
    #[prost(string, tag = "4")]
    pub idempotency_key: String,
    #[prost(string, tag = "5")]
    pub timestamp: String,
    #[prost(string, tag = "6")]
    pub channel: String,
    #[prost(string, tag = "7")]
    pub sender_id: String,
    #[prost(string, tag = "8")]
    pub chat_id: String,
    #[prost(string, tag = "9")]
    pub text: String,
    #[prost(string, tag = "10")]
    pub tier: String,
    #[prost(string, tag = "11")]
    pub approval_token: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct AgentReplyEvent {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub status: String,
    #[prost(int32, tag = "3")]
    pub vault_hits: i32,
    #[prost(string, tag = "4")]
    pub provider: String,
    #[prost(string, tag = "5")]
    pub model: String,
    #[prost(string, tag = "6")]
    pub reply: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SentinelAlertEvent {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub service: String,
    #[prost(string, tag = "3")]
    pub target: String,
    #[prost(string, tag = "4")]
    pub url: String,
    #[prost(int32, tag = "5")]
    pub status_code: i32,
    #[prost(string, tag = "6")]
    pub error: String,
    #[prost(map = "string, string", tag = "7")]
    pub headers: HashMap<String, String>,
    #[prost(string, tag = "8")]
    pub summary: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DailyBriefEvent {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub service: String,
    #[prost(string, repeated, tag = "3")]
    pub bullets: Vec<String>,
    #[prost(string, repeated, tag = "4")]
    pub scope_creep_flags: Vec<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct CompileSkillEvent {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub service: String,
    #[prost(string, tag = "3")]
    pub workflow: String,
    #[prost(int32, tag = "4")]
    pub count: i32,
    #[prost(int32, tag = "5")]
    pub distinct_traces: i32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct WorkerJobRequest {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub worker: String,
    #[prost(bytes = "vec", tag = "3")]
    pub payload_json: Vec<u8>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct WorkerJobResult {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub worker: String,
    #[prost(string, tag = "3")]
    pub status: String,
    #[prost(bytes = "vec", tag = "4")]
    pub output_json: Vec<u8>,
    #[prost(string, tag = "5")]
    pub error: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct QueryJobRequest {
    #[prost(message, optional, tag = "1")]
    pub envelope: Option<ContextEnvelope>,
    #[prost(string, tag = "2")]
    pub query: String,
}
