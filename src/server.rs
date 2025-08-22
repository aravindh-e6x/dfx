use crate::catalog::TableCatalog;
use crate::config::DfxConfig;
use crate::engine::QueryEngine;
use crate::error::Result;
use crate::handlers::{self, AppState};
use crate::handlers_v2;
use crate::jobs::JobManager;
use crate::storage::StorageRegistry;
use axum::{
    routing::{delete, get, post},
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
    
    // Initialize table catalog (optional)
    let catalog = if let Ok(db_path) = std::env::var("DFX_CATALOG_PATH") {
        info!("Initializing table catalog at: {}", db_path);
        Some(Arc::new(TableCatalog::new(&db_path).await?))
    } else {
        info!("Table catalog disabled (set DFX_CATALOG_PATH to enable)");
        None
    };
    
    // Initialize query engine
    let mut engine = QueryEngine::new(
        storage_registry.clone(),
        config.datafusion.clone(),
    )?;
    
    if let Some(ref catalog) = catalog {
        engine = engine.with_catalog(catalog.clone());
    }
    
    let engine = Arc::new(engine);
    
    // Initialize job manager
    let job_manager = Arc::new(JobManager::new(100, 3600)); // Max 100 jobs, 1 hour TTL
    
    // Create application state
    let state = Arc::new(AppState {
        engine,
        job_manager,
        catalog,
        start_time: Instant::now(),
    });
    
    // Build the router
    let app = Router::new()
        // Query endpoints
        .route("/v1/query", post(handlers::execute_query))
        .route("/v1/query/:id", get(handlers_v2::get_query_status))
        .route("/v1/query/:id", delete(handlers_v2::cancel_query))
        
        // Table management endpoints
        .route("/v1/table", post(handlers::register_table))
        .route("/v1/tables", get(handlers_v2::list_tables))
        .route("/v1/table/:name", get(handlers_v2::get_table))
        .route("/v1/table/:name", delete(handlers_v2::delete_table))
        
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
    
    info!("DFX server listening on {}", addr);
    
    // Run the server
    axum::serve(listener, app)
        .await
        .map_err(|e| crate::error::DfxError::Io(e))?;
    
    Ok(())
}