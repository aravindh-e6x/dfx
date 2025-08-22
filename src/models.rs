use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct QueryRequest {
    pub sql: String,
    #[serde(default = "default_format")]
    pub format: ResponseFormat,
    #[serde(default)]
    pub r#async: bool,
    #[serde(default = "default_timeout")]
    pub timeout_seconds: u64,
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(rename_all = "lowercase")]
pub enum ResponseFormat {
    Json,
    Csv,
    Arrow,
    Parquet,
}

fn default_format() -> ResponseFormat {
    ResponseFormat::Json
}

fn default_timeout() -> u64 {
    300 // 5 minutes
}

fn default_max_rows() -> usize {
    10000
}

#[derive(Debug, Serialize)]
pub struct QueryResponse {
    pub query_id: Uuid,
    pub status: QueryStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<QueryData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<QueryMetadata>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
#[serde(rename_all = "lowercase")]
pub enum QueryStatus {
    Queued,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum QueryData {
    Json(Vec<serde_json::Value>),
    Csv(String),
    Arrow(Vec<u8>),
}

#[derive(Debug, Serialize, Clone)]
pub struct QueryMetadata {
    pub row_count: usize,
    pub execution_time_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_scanned: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct RegisterTableRequest {
    pub name: String,
    pub location: String,
    pub format: FileFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<serde_json::Value>,
    #[serde(default)]
    pub partition_cols: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    Parquet,
    Csv,
    Json,
    Avro,
}

#[derive(Debug, Serialize)]
pub struct TableInfo {
    pub name: String,
    pub location: String,
    pub format: FileFormat,
    pub schema: serde_json::Value,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
    pub uptime_seconds: u64,
}