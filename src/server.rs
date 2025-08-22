use crate::config::DfxConfig;
use crate::engine::QueryEngine;
use crate::error::Result;
use crate::handlers::{self, AppState};
use crate::storage::StorageRegistry;
use axum::{
    routing::{get, post},
    Router,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::info;

pub async fn start_server(config: DfxConfig) -> Result<()> {
    // Initialize storage registry
    let storage_registry = Arc::new(StorageRegistry::new(&config.storage)?);
    
    // Initialize query engine
    let engine = Arc::new(QueryEngine::new(
        storage_registry.clone(),
        config.datafusion.clone(),
    )?);
    
    // Create application state
    let state = Arc::new(AppState {
        engine,
        start_time: Instant::now(),
    });
    
    // Build the router
    let app = Router::new()
        // Query endpoints
        .route("/v1/query", post(handlers::execute_query))
        
        // Table management endpoints
        .route("/v1/table", post(handlers::register_table))
        
        // Health and readiness endpoints
        .route("/health", get(handlers::health_check))
        .route("/ready", get(handlers::ready_check))
        
        // Add state
        .with_state(state)
        
        // Add middleware
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http());
    
    // Create the server address
    let addr = SocketAddr::from((
        config.server.host.parse::<std::net::IpAddr>()
            .expect("Invalid host address"),
        config.server.port,
    ));
    
    info!("Starting DFX server on {}", addr);
    
    // Create the server
    let listener = tokio::net::TcpListener::bind(addr).await
        .map_err(|e| crate::error::DfxError::Io(e))?;
    
    // Run the server
    axum::serve(listener, app)
        .await
        .map_err(|e| crate::error::DfxError::Io(e))?;
    
    Ok(())
}