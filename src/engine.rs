use crate::catalog::TableCatalog;
use crate::config::DataFusionConfig;
use crate::error::{DfxError, Result};
use crate::models::{QueryData, QueryMetadata, ResponseFormat};
use crate::storage::StorageRegistry;
use arrow::record_batch::RecordBatch;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::json::JsonFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::context::SessionContext;
use datafusion::execution::runtime_env::{RuntimeConfig, RuntimeEnv};
use datafusion::prelude::*;
use datafusion::prelude::SessionConfig;
use std::sync::Arc;
use std::time::Instant;
use tokio::time::{timeout, Duration};
use tracing::{debug, info};

pub struct QueryEngine {
    storage_registry: Arc<StorageRegistry>,
    config: DataFusionConfig,
    runtime: Arc<RuntimeEnv>,
    catalog: Option<Arc<TableCatalog>>,
}

impl QueryEngine {
    pub fn new(storage_registry: Arc<StorageRegistry>, config: DataFusionConfig) -> Result<Self> {
        let runtime_config = RuntimeConfig::new();

        let runtime = Arc::new(RuntimeEnv::new(runtime_config)?);

        Ok(Self {
            storage_registry,
            config,
            runtime,
            catalog: None,
        })
    }

    pub fn with_catalog(mut self, catalog: Arc<TableCatalog>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    pub fn create_context(&self) -> SessionContext {
        let session_config = SessionConfig::new()
            .with_batch_size(self.config.batch_size)
            .with_target_partitions(self.config.target_partitions);

        SessionContext::with_config_rt(session_config, self.runtime.clone())
    }

    pub async fn execute_query(
        &self,
        sql: &str,
        format: ResponseFormat,
        timeout_seconds: u64,
        max_rows: usize,
    ) -> Result<(QueryData, QueryMetadata)> {
        let start = Instant::now();
        
        // Create a new session context for this query
        let ctx = SessionContext::with_config_rt(
            SessionConfig::new()
                .with_target_partitions(self.config.target_partitions)
                .with_batch_size(self.config.batch_size),
            self.runtime.clone(),
        );
        
        // Configure the context
        ctx.sql_with_options(
            "SET datafusion.execution.target_partitions = 8",
            SQLOptions::new(),
        )
        .await?;

        // Parse the SQL to extract table references
        self.auto_register_tables(&ctx, sql).await?;

        info!("Executing query: {}", sql);
        
        // Execute the query with timeout
        let df = timeout(
            Duration::from_secs(timeout_seconds),
            ctx.sql(sql),
        )
        .await
        .map_err(|_| DfxError::QueryTimeout)??;

        // Collect results with row limit
        let batches = timeout(
            Duration::from_secs(timeout_seconds),
            df.limit(0, Some(max_rows))?.collect(),
        )
        .await
        .map_err(|_| DfxError::QueryTimeout)??;

        let execution_time_ms = start.elapsed().as_millis() as u64;
        let row_count = batches.iter().map(|b| b.num_rows()).sum();
        
        debug!("Query completed in {}ms, returned {} rows", execution_time_ms, row_count);

        // Format results based on requested format
        let data = self.format_results(&batches, format)?;
        
        let metadata = QueryMetadata {
            row_count,
            execution_time_ms,
            bytes_scanned: None, // TODO: Track bytes scanned
        };

        Ok((data, metadata))
    }

    async fn auto_register_tables(&self, ctx: &SessionContext, sql: &str) -> Result<()> {
        // First, register any tables from the catalog
        if let Some(catalog) = &self.catalog {
            // Find table references in the SQL
            let table_pattern = regex::Regex::new(r"(?i)FROM\s+([a-zA-Z_][a-zA-Z0-9_]*)").unwrap();
            for cap in table_pattern.captures_iter(sql) {
                if let Some(table_match) = cap.get(1) {
                    let table_name = table_match.as_str();
                    
                    // Check if this table exists in the catalog
                    if let Ok(Some(table_entry)) = catalog.get_table(table_name).await {
                        info!("Registering table '{}' from catalog", table_name);
                        self.register_table_from_path(ctx, &table_entry.location, Some(table_name)).await?;
                    }
                }
            }
        }
        
        // Look for quoted file paths in FROM clauses
        // Matches patterns like: FROM '/path/to/file.csv' or FROM "s3://bucket/file.parquet"
        let patterns = [
            r"(?i)FROM\s+'([^']+)'",
            r#"(?i)FROM\s+"([^"]+)""#,
            r"(?i)FROM\s+`([^`]+)`",
        ];
        
        for pattern in &patterns {
            let re = regex::Regex::new(pattern).unwrap();
            for cap in re.captures_iter(sql) {
                if let Some(path_match) = cap.get(1) {
                    let path = path_match.as_str();
                    // Check if it looks like a file path or URL
                    if path.contains('/') || path.contains('\\') || path.starts_with("s3://") {
                        info!("Auto-registering table from path: {}", path);
                        // Register with the full path as the table name so SQL can refer to it
                        self.register_table_from_path(ctx, path, Some(path)).await?;
                    }
                }
            }
        }
        
        Ok(())
    }

    pub async fn register_table_from_path(
        &self,
        ctx: &SessionContext,
        path: &str,
        table_name: Option<&str>,
    ) -> Result<()> {
        // Determine the file format from the path
        let format = if path.ends_with(".parquet") {
            "parquet"
        } else if path.ends_with(".csv") {
            "csv"
        } else if path.ends_with(".json") || path.ends_with(".jsonl") {
            "json"
        } else {
            "parquet" // Default to parquet
        };

        // Generate a table name if not provided
        let name = table_name.unwrap_or_else(|| {
            path.split('/').last()
                .unwrap_or("table")
                .trim_end_matches(&format!(".{}", format))
        });

        // Parse the URL
        let table_url = if path.starts_with("s3://") || path.starts_with("file://") {
            ListingTableUrl::parse(path)?
        } else {
            // Treat as local file path
            let absolute_path = if std::path::Path::new(path).is_absolute() {
                path.to_string()
            } else {
                std::env::current_dir()?.join(path).to_string_lossy().to_string()
            };
            ListingTableUrl::parse(&format!("file://{}", absolute_path))?
        };

        // Create listing options based on format
        let listing_options = match format {
            "parquet" => ListingOptions::new(Arc::new(ParquetFormat::default())),
            "csv" => ListingOptions::new(Arc::new(CsvFormat::default())),
            "json" => ListingOptions::new(Arc::new(JsonFormat::default())),
            _ => return Err(DfxError::Config(format!("Unsupported format: {}", format))),
        };

        // Create the listing table config
        let config = ListingTableConfig::new(table_url)
            .with_listing_options(listing_options);

        // Infer schema
        let resolved_config = config.infer_schema(&ctx.state()).await?;
        
        // Create the table
        let table = ListingTable::try_new(resolved_config)?;
        
        // Register the table
        ctx.register_table(name, Arc::new(table))?;
        
        info!("Registered table '{}' from path: {}", name, path);
        Ok(())
    }

    fn format_results(&self, batches: &[RecordBatch], format: ResponseFormat) -> Result<QueryData> {
        match format {
            ResponseFormat::Json => {
                let mut json_rows = Vec::new();
                for batch in batches {
                    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
                    writer.write_batches(&[batch])?;
                    writer.finish()?;
                    let json_data = writer.into_inner();
                    
                    let json_str = String::from_utf8(json_data)
                        .map_err(|e| DfxError::Internal(format!("Invalid UTF-8: {}", e)))?;
                    
                    // Parse as JSON array
                    let values: Vec<serde_json::Value> = serde_json::from_str(&json_str)
                        .map_err(|e| DfxError::Internal(format!("Failed to parse JSON: {}", e)))?;
                    json_rows.extend(values);
                }
                Ok(QueryData::Json(json_rows))
            }
            ResponseFormat::Csv => {
                let mut buffer = Vec::new();
                {
                    let mut csv_writer = arrow::csv::Writer::new(&mut buffer);
                    for batch in batches {
                        csv_writer.write(batch)?;
                    }
                }
                Ok(QueryData::Csv(String::from_utf8_lossy(&buffer).to_string()))
            }
            ResponseFormat::Arrow => {
                // Return Arrow IPC format
                let mut arrow_data = Vec::new();
                {
                    let mut writer = arrow::ipc::writer::StreamWriter::try_new(
                        &mut arrow_data,
                        &batches[0].schema(),
                    )?;
                    for batch in batches {
                        writer.write(batch)?;
                    }
                    writer.finish()?;
                }
                Ok(QueryData::Arrow(arrow_data))
            }
            ResponseFormat::Parquet => {
                // For now, return as Arrow format
                // In production, would write actual Parquet bytes
                let mut arrow_data = Vec::new();
                {
                    let mut writer = arrow::ipc::writer::StreamWriter::try_new(
                        &mut arrow_data,
                        &batches[0].schema(),
                    )?;
                    for batch in batches {
                        writer.write(batch)?;
                    }
                    writer.finish()?;
                }
                Ok(QueryData::Arrow(arrow_data))
            }
        }
    }
}