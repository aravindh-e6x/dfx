use crate::engine::QueryEngine;
use crate::error::Result;
use crate::models::{
    HealthResponse, QueryRequest, QueryResponse, QueryStatus, RegisterTableRequest, TableInfo,
};
use axum::extract::State;
use axum::Json;
use std::sync::Arc;
use std::time::Instant;
use tracing::info;
use uuid::Uuid;

pub struct AppState {
    pub engine: Arc<QueryEngine>,
    pub start_time: Instant,
}

pub async fn execute_query(
    State(state): State<Arc<AppState>>,
    Json(request): Json<QueryRequest>,
) -> Result<Json<QueryResponse>> {
    let query_id = Uuid::new_v4();
    info!("Received query request: {}", query_id);
    
    // For now, we only support synchronous queries
    if request.r#async {
        return Ok(Json(QueryResponse {
            query_id,
            status: QueryStatus::Failed,
            data: None,
            metadata: None,
            error: Some("Async queries not yet implemented".to_string()),
        }));
    }

    // Execute the query
    match state
        .engine
        .execute_query(
            &request.sql,
            request.format,
            request.timeout_seconds,
            request.max_rows,
        )
        .await
    {
        Ok((data, metadata)) => Ok(Json(QueryResponse {
            query_id,
            status: QueryStatus::Completed,
            data: Some(data),
            metadata: Some(metadata),
            error: None,
        })),
        Err(e) => {
            tracing::error!("Query execution failed: {}", e);
            Ok(Json(QueryResponse {
                query_id,
                status: QueryStatus::Failed,
                data: None,
                metadata: None,
                error: Some(e.to_string()),
            }))
        }
    }
}

pub async fn register_table(
    State(state): State<Arc<AppState>>,
    Json(request): Json<RegisterTableRequest>,
) -> Result<Json<TableInfo>> {
    info!("Registering table: {}", request.name);
    
    // Create a temporary session context to register the table
    let ctx = datafusion::prelude::SessionContext::new();
    
    // Register the table
    state
        .engine
        .register_table_from_path(&ctx, &request.location, Some(&request.name))
        .await?;
    
    // Get the registered table to retrieve schema
    let table = ctx.table(&request.name).await?;
    let schema = table.schema();
    
    // Convert schema to JSON
    let schema_json = serde_json::json!({
        "fields": schema.fields().iter().map(|f| {
            serde_json::json!({
                "name": f.name(),
                "type": format!("{:?}", f.data_type()),
                "nullable": f.is_nullable(),
            })
        }).collect::<Vec<_>>()
    });
    
    Ok(Json(TableInfo {
        name: request.name,
        location: request.location,
        format: request.format,
        schema: schema_json,
    }))
}

pub async fn health_check(State(state): State<Arc<AppState>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_seconds: state.start_time.elapsed().as_secs(),
    })
}

pub async fn ready_check(State(_state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "ready": true,
    }))
}