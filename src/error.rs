use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum DfxError {
    #[error("Invalid SQL: {0}")]
    InvalidSql(String),

    #[error("Table not found: {0}")]
    TableNotFound(String),

    #[error("Storage error: {0}")]
    Storage(#[from] object_store::Error),

    #[error("DataFusion error: {0}")]
    DataFusion(#[from] datafusion::error::DataFusionError),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Query timeout")]
    QueryTimeout,

    #[error("Internal error: {0}")]
    Internal(String),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: ErrorDetail,
}

#[derive(Debug, Serialize)]
struct ErrorDetail {
    code: String,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<serde_json::Value>,
}

impl IntoResponse for DfxError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            DfxError::InvalidSql(_) => (StatusCode::BAD_REQUEST, "INVALID_SQL"),
            DfxError::TableNotFound(_) => (StatusCode::NOT_FOUND, "TABLE_NOT_FOUND"),
            DfxError::QueryTimeout => (StatusCode::REQUEST_TIMEOUT, "QUERY_TIMEOUT"),
            DfxError::Config(_) => (StatusCode::INTERNAL_SERVER_ERROR, "CONFIG_ERROR"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };

        let error_response = ErrorResponse {
            error: ErrorDetail {
                code: code.to_string(),
                message: self.to_string(),
                details: None,
            },
        };

        (status, axum::Json(error_response)).into_response()
    }
}

pub type Result<T> = std::result::Result<T, DfxError>;