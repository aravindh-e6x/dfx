use crate::catalog::TableCatalog;
use crate::engine::QueryEngine;
use crate::error::{DfxError, Result};
use crate::jobs::JobManager;
use crate::models::{
    HealthResponse, QueryRequest, QueryResponse, QueryStatus, RegisterTableRequest, TableInfo,
};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use std::sync::Arc;
use std::time::Instant;
use tracing::{error, info};
use uuid::Uuid;

pub struct AppState {
    pub engine: Arc<QueryEngine>,
    pub job_manager: Arc<JobManager>,
    pub catalog: Option<Arc<TableCatalog>>,
    pub start_time: Instant,
}

pub async fn execute_query(
    State(state): State<Arc<AppState>>,
    Json(request): Json<QueryRequest>,
) -> Result<impl IntoResponse> {
    info!("Received query request");
    
    if request.r#async {
        // Async query execution
        let job_id = state.job_manager.create_job(request.sql.clone())?;
        info!("Created async job: {}", job_id);
        
        // Spawn background task to execute query
        let engine = state.engine.clone();
        let job_manager = state.job_manager.clone();
        let sql = request.sql.clone();
        let format = request.format.clone();
        let timeout_seconds = request.timeout_seconds;
        let max_rows = request.max_rows;
        
        tokio::spawn(async move {
            // Mark job as running
            job_manager.update_job(&job_id, |job| job.start());
            
            // Execute the query
            match engine
                .execute_query(&sql, format, timeout_seconds, max_rows)
                .await
            {
                Ok((data, metadata)) => {
                    job_manager.update_job(&job_id, |job| {
                        job.complete(data, metadata);
                    });
                }
                Err(e) => {
                    error!("Async query failed: {}", e);
                    job_manager.update_job(&job_id, |job| {
                        job.fail(e.to_string());
                    });
                }
            }
        });
        
        // Return 202 Accepted with job ID
        Ok((
            StatusCode::ACCEPTED,
            Json(QueryResponse {
                query_id: job_id,
                status: QueryStatus::Queued,
                data: None,
                metadata: None,
                error: None,
            }),
        ))
    } else {
        // Synchronous query execution
        let query_id = Uuid::new_v4();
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
            Ok((data, metadata)) => Ok((
                StatusCode::OK,
                Json(QueryResponse {
                    query_id,
                    status: QueryStatus::Completed,
                    data: Some(data),
                    metadata: Some(metadata),
                    error: None,
                }),
            )),
            Err(e) => {
                error!("Query execution failed: {}", e);
                Ok((
                    StatusCode::OK,
                    Json(QueryResponse {
                        query_id,
                        status: QueryStatus::Failed,
                        data: None,
                        metadata: None,
                        error: Some(e.to_string()),
                    }),
                ))
            }
        }
    }
}

pub async fn register_table(
    State(state): State<Arc<AppState>>,
    Json(request): Json<RegisterTableRequest>,
) -> Result<impl IntoResponse> {
    info!("Registering table: {}", request.name);
    
    if let Some(catalog) = &state.catalog {
        // Create a temporary session context to infer schema
        let ctx = datafusion::prelude::SessionContext::new();
        
        // Register the table temporarily to get its schema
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
        
        // Save to catalog
        catalog.register_table(
            &request.name,
            &request.location,
            &request.format,
            &schema_json,
            &request.partition_cols,
        ).await?;
        
        Ok((
            StatusCode::CREATED,
            Json(TableInfo {
                name: request.name,
                location: request.location,
                format: request.format,
                schema: schema_json,
            }),
        ))
    } else {
        Err(DfxError::Config("Catalog not configured".to_string()))
    }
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