use crate::error::{DfxError, Result};
use crate::models::{FileFormat, TableInfo};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use sqlx::{FromRow, Row};
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use tracing::info;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct TableEntry {
    pub name: String,
    pub location: String,
    pub format: String,
    pub schema_json: String,
    pub partition_columns: String, // JSON array
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub struct TableCatalog {
    pool: Arc<SqlitePool>,
}

impl TableCatalog {
    pub async fn new(db_path: &str) -> Result<Self> {
        // Create database directory if it doesn't exist
        if let Some(parent) = Path::new(db_path).parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| DfxError::Io(e))?;
        }

        let options = SqliteConnectOptions::from_str(db_path)
            .map_err(|e| DfxError::Config(format!("Invalid database path: {}", e)))?
            .create_if_missing(true);

        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await
            .map_err(|e| DfxError::Config(format!("Failed to connect to database: {}", e)))?;

        // Create tables if they don't exist
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS tables (
                name TEXT PRIMARY KEY NOT NULL,
                location TEXT NOT NULL,
                format TEXT NOT NULL,
                schema_json TEXT NOT NULL,
                partition_columns TEXT NOT NULL DEFAULT '[]',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            "#
        )
        .execute(&pool)
        .await
        .map_err(|e| DfxError::Config(format!("Failed to create tables: {}", e)))?;
        
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_tables_format ON tables(format)")
            .execute(&pool)
            .await
            .map_err(|e| DfxError::Config(format!("Failed to create index: {}", e)))?;

        Ok(Self {
            pool: Arc::new(pool),
        })
    }

    pub async fn register_table(
        &self,
        name: &str,
        location: &str,
        format: &FileFormat,
        schema: &serde_json::Value,
        partition_columns: &[String],
    ) -> Result<()> {
        let format_str = match format {
            FileFormat::Parquet => "parquet",
            FileFormat::Csv => "csv",
            FileFormat::Json => "json",
            FileFormat::Avro => "avro",
        };

        let partition_json = serde_json::to_string(partition_columns)
            .map_err(|e| DfxError::Internal(format!("Failed to serialize partitions: {}", e)))?;

        let schema_json = serde_json::to_string(schema)
            .map_err(|e| DfxError::Internal(format!("Failed to serialize schema: {}", e)))?;

        sqlx::query(
            r#"
            INSERT INTO tables (name, location, format, schema_json, partition_columns)
            VALUES (?1, ?2, ?3, ?4, ?5)
            ON CONFLICT(name) DO UPDATE SET
                location = excluded.location,
                format = excluded.format,
                schema_json = excluded.schema_json,
                partition_columns = excluded.partition_columns,
                updated_at = CURRENT_TIMESTAMP
            "#
        )
        .bind(name)
        .bind(location)
        .bind(format_str)
        .bind(schema_json)
        .bind(partition_json)
        .execute(self.pool.as_ref())
        .await
        .map_err(|e| DfxError::Internal(format!("Failed to register table: {}", e)))?;

        info!("Registered table '{}' at location: {}", name, location);
        Ok(())
    }

    pub async fn get_table(&self, name: &str) -> Result<Option<TableEntry>> {
        let row = sqlx::query_as::<_, TableEntry>(
            r#"
            SELECT 
                name,
                location,
                format,
                schema_json,
                partition_columns,
                created_at,
                updated_at
            FROM tables
            WHERE name = ?1
            "#
        )
        .bind(name)
        .fetch_optional(self.pool.as_ref())
        .await
        .map_err(|e| DfxError::Internal(format!("Failed to get table: {}", e)))?;

        Ok(row)
    }

    pub async fn list_tables(&self) -> Result<Vec<TableInfo>> {
        let rows = sqlx::query(
            r#"
            SELECT name, location, format, schema_json
            FROM tables
            ORDER BY name
            "#
        )
        .fetch_all(self.pool.as_ref())
        .await
        .map_err(|e| DfxError::Internal(format!("Failed to list tables: {}", e)))?;

        let mut tables = Vec::new();
        for row in rows {
            let name: String = row.get("name");
            let location: String = row.get("location");
            let format_str: String = row.get("format");
            let schema_json: String = row.get("schema_json");
            
            let format = match format_str.as_str() {
                "parquet" => FileFormat::Parquet,
                "csv" => FileFormat::Csv,
                "json" => FileFormat::Json,
                "avro" => FileFormat::Avro,
                _ => FileFormat::Parquet,
            };

            let schema: serde_json::Value = serde_json::from_str(&schema_json)
                .unwrap_or_else(|_| serde_json::json!({}));

            tables.push(TableInfo {
                name,
                location,
                format,
                schema,
            });
        }

        Ok(tables)
    }

    pub async fn delete_table(&self, name: &str) -> Result<bool> {
        let result = sqlx::query(r#"DELETE FROM tables WHERE name = ?1"#)
        .bind(name)
        .execute(self.pool.as_ref())
        .await
        .map_err(|e| DfxError::Internal(format!("Failed to delete table: {}", e)))?;

        Ok(result.rows_affected() > 0)
    }

    pub async fn table_exists(&self, name: &str) -> Result<bool> {
        let count: i64 = sqlx::query_scalar(r#"SELECT COUNT(*) FROM tables WHERE name = ?1"#)
        .bind(name)
        .fetch_one(self.pool.as_ref())
        .await
        .map_err(|e| DfxError::Internal(format!("Failed to check table existence: {}", e)))?;

        Ok(count > 0)
    }
}