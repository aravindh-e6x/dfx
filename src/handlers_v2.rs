use crate::error::{DfxError, Result};
use crate::models::{QueryResponse, TableInfo};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use std::sync::Arc;
use tracing::info;
use uuid::Uuid;

use super::handlers::AppState;

// Get query status and results
pub async fn get_query_status(
    State(state): State<Arc<AppState>>,
    Path(query_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    info!("Getting status for query: {}", query_id);
    
    if let Some(job) = state.job_manager.get_job(&query_id) {
        Ok((
            StatusCode::OK,
            Json(QueryResponse {
                query_id,
                status: job.status,
                data: job.data,
                metadata: job.metadata,
                error: job.error,
            }),
        ))
    } else {
        Err(DfxError::Internal(format!("Query {} not found", query_id)))
    }
}

// Cancel a running query
pub async fn cancel_query(
    State(state): State<Arc<AppState>>,
    Path(query_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    info!("Cancelling query: {}", query_id);
    
    if state.job_manager.cancel_job(&query_id) {
        Ok((
            StatusCode::OK,
            Json(serde_json::json!({
                "message": "Query cancelled",
                "query_id": query_id
            })),
        ))
    } else {
        Err(DfxError::Internal(format!("Query {} not found or already completed", query_id)))
    }
}

// List all tables in the catalog
pub async fn list_tables(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<TableInfo>>> {
    if let Some(catalog) = &state.catalog {
        let tables = catalog.list_tables().await?;
        Ok(Json(tables))
    } else {
        Ok(Json(vec![]))
    }
}

// Get a specific table's information
pub async fn get_table(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
) -> Result<impl IntoResponse> {
    if let Some(catalog) = &state.catalog {
        if let Some(table) = catalog.get_table(&table_name).await? {
            let format = match table.format.as_str() {
                "parquet" => crate::models::FileFormat::Parquet,
                "csv" => crate::models::FileFormat::Csv,
                "json" => crate::models::FileFormat::Json,
                "avro" => crate::models::FileFormat::Avro,
                _ => crate::models::FileFormat::Parquet,
            };
            
            let schema: serde_json::Value = serde_json::from_str(&table.schema_json)
                .unwrap_or_else(|_| serde_json::json!({}));
            
            Ok((
                StatusCode::OK,
                Json(TableInfo {
                    name: table.name,
                    location: table.location,
                    format,
                    schema,
                }),
            ))
        } else {
            Err(DfxError::TableNotFound(table_name))
        }
    } else {
        Err(DfxError::Config("Catalog not configured".to_string()))
    }
}

// Delete a table from the catalog
pub async fn delete_table(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
) -> Result<impl IntoResponse> {
    if let Some(catalog) = &state.catalog {
        if catalog.delete_table(&table_name).await? {
            Ok((
                StatusCode::OK,
                Json(serde_json::json!({
                    "message": "Table deleted",
                    "table": table_name
                })),
            ))
        } else {
            Err(DfxError::TableNotFound(table_name))
        }
    } else {
        Err(DfxError::Config("Catalog not configured".to_string()))
    }
}