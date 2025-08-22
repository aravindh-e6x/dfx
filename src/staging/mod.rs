use crate::error::Result;
use crate::models::QueryData;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub mod local;
pub mod s3;

/// Staging backend trait for different storage systems
#[async_trait]
pub trait StagingBackend: Send + Sync {
    /// Write query results to staging area
    async fn write_fragment(
        &self,
        job_id: &str,
        fragment_id: &str,
        data: &QueryData,
        format: StagingFormat,
    ) -> Result<StagingLocation>;
    
    /// Read fragment results from staging
    async fn read_fragment(
        &self,
        location: &StagingLocation,
    ) -> Result<QueryData>;
    
    /// List all fragments for a job
    async fn list_fragments(&self, job_id: &str) -> Result<Vec<StagingLocation>>;
    
    /// Delete staging data for a job
    async fn cleanup_job(&self, job_id: &str) -> Result<()>;
    
    /// Delete specific fragment
    async fn cleanup_fragment(&self, location: &StagingLocation) -> Result<()>;
    
    /// Get storage statistics
    async fn get_stats(&self, location: &StagingLocation) -> Result<StagingStats>;
}

/// Staging data format
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StagingFormat {
    Parquet,
    Csv,
    Json,
    Arrow,
}

/// Location of staged data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagingLocation {
    pub backend: String,
    pub path: String,
    pub format: StagingFormat,
    pub created_at: DateTime<Utc>,
    pub size_bytes: Option<usize>,
}

/// Statistics about staged data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagingStats {
    pub size_bytes: usize,
    pub row_count: Option<usize>,
    pub created_at: DateTime<Utc>,
    pub last_accessed: Option<DateTime<Utc>>,
}

/// Configuration for staging
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagingConfig {
    pub backend: StagingBackendType,
    pub base_path: String,
    pub format: StagingFormat,
    pub compression: Option<CompressionType>,
    pub ttl_hours: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StagingBackendType {
    Local,
    S3,
    Gcs,
    Azure,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionType {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl Default for StagingConfig {
    fn default() -> Self {
        Self {
            backend: StagingBackendType::Local,
            base_path: "/tmp/dfx/staging".to_string(),
            format: StagingFormat::Parquet,
            compression: Some(CompressionType::Snappy),
            ttl_hours: Some(24),
        }
    }
}

/// Staging manager that handles cleanup and lifecycle
pub struct StagingManager {
    backend: Box<dyn StagingBackend>,
    config: StagingConfig,
}

impl StagingManager {
    pub fn new(backend: Box<dyn StagingBackend>, config: StagingConfig) -> Self {
        Self { backend, config }
    }
    
    /// Create from configuration
    pub fn from_config(config: StagingConfig) -> Result<Self> {
        let backend: Box<dyn StagingBackend> = match config.backend {
            StagingBackendType::Local => {
                Box::new(local::LocalStagingBackend::new(&config.base_path)?)
            }
            StagingBackendType::S3 => {
                Box::new(s3::S3StagingBackend::new(&config.base_path)?)
            }
            _ => {
                return Err(crate::error::DfxError::Config(
                    format!("Unsupported staging backend: {:?}", config.backend)
                ))
            }
        };
        
        Ok(Self { backend, config })
    }
    
    /// Write fragment data
    pub async fn write_fragment(
        &self,
        job_id: &str,
        fragment_id: &str,
        data: &QueryData,
    ) -> Result<StagingLocation> {
        self.backend.write_fragment(
            job_id,
            fragment_id,
            data,
            self.config.format.clone(),
        ).await
    }
    
    /// Read fragment data
    pub async fn read_fragment(&self, location: &StagingLocation) -> Result<QueryData> {
        self.backend.read_fragment(location).await
    }
    
    /// Clean up old staging data
    pub async fn cleanup_expired(&self) -> Result<usize> {
        if let Some(ttl_hours) = self.config.ttl_hours {
            let cutoff = Utc::now() - Duration::hours(ttl_hours as i64);
            // TODO: Implement TTL-based cleanup
            Ok(0)
        } else {
            Ok(0)
        }
    }
    
    /// Get staging path for a job
    pub fn get_job_path(&self, job_id: &str) -> String {
        format!("{}/{}", self.config.base_path, job_id)
    }
    
    /// Get staging path for a fragment
    pub fn get_fragment_path(&self, job_id: &str, fragment_id: &str) -> String {
        format!("{}/{}/{}", self.config.base_path, job_id, fragment_id)
    }
}