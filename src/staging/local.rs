use super::{StagingBackend, StagingLocation, StagingFormat, StagingStats};
use crate::error::{DfxError, Result};
use crate::models::QueryData;
use async_trait::async_trait;
use chrono::Utc;
use std::fs;
use std::path::{Path, PathBuf};
use tokio::fs as async_fs;
use tokio::io::AsyncWriteExt;
use tracing::{debug, info};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use std::fs::File;

pub struct LocalStagingBackend {
    base_path: PathBuf,
}

impl LocalStagingBackend {
    pub fn new(base_path: &str) -> Result<Self> {
        let path = PathBuf::from(base_path);
        
        // Create base directory if it doesn't exist
        fs::create_dir_all(&path)
            .map_err(|e| DfxError::Internal(format!("Failed to create staging directory: {}", e)))?;
        
        Ok(Self { base_path: path })
    }
    
    fn get_fragment_path(&self, job_id: &str, fragment_id: &str) -> PathBuf {
        self.base_path.join(job_id).join(fragment_id)
    }
    
    fn get_data_file(&self, job_id: &str, fragment_id: &str, format: &StagingFormat) -> PathBuf {
        let ext = match format {
            StagingFormat::Parquet => "parquet",
            StagingFormat::Csv => "csv",
            StagingFormat::Json => "json",
            StagingFormat::Arrow => "arrow",
        };
        
        self.get_fragment_path(job_id, fragment_id).join(format!("data.{}", ext))
    }
    
    // Helper method to write RecordBatches as Parquet
    pub fn write_record_batches_as_parquet(
        &self,
        batches: &[RecordBatch],
        file_path: &PathBuf,
    ) -> Result<usize> {
        // Even for empty results, we need at least the schema
        // DataFusion should give us at least one batch with schema even if no rows
        if batches.is_empty() {
            return Err(DfxError::Internal(
                "Cannot write parquet without at least schema information".to_string()
            ));
        }
        
        let file = File::create(file_path)
            .map_err(|e| DfxError::Internal(format!("Failed to create parquet file: {}", e)))?;
        
        let mut writer = ArrowWriter::try_new(
            file,
            batches[0].schema(),
            None
        ).map_err(|e| DfxError::Internal(format!("Failed to create parquet writer: {}", e)))?;
        
        let mut total_size = 0;
        for batch in batches {
            // Write even empty batches to preserve schema
            writer.write(batch)
                .map_err(|e| DfxError::Internal(format!("Failed to write batch: {}", e)))?;
            total_size += batch.get_array_memory_size();
        }
        
        writer.close()
            .map_err(|e| DfxError::Internal(format!("Failed to close parquet writer: {}", e)))?;
        
        // Get actual file size
        let metadata = std::fs::metadata(file_path)
            .map_err(|e| DfxError::Internal(format!("Failed to get file metadata: {}", e)))?;
        
        Ok(metadata.len() as usize)
    }
}

#[async_trait]
impl StagingBackend for LocalStagingBackend {
    async fn write_fragment(
        &self,
        job_id: &str,
        fragment_id: &str,
        data: &QueryData,
        format: StagingFormat,
    ) -> Result<StagingLocation> {
        let fragment_dir = self.get_fragment_path(job_id, fragment_id);
        
        // Create directory
        async_fs::create_dir_all(&fragment_dir)
            .await
            .map_err(|e| DfxError::Internal(format!("Failed to create fragment directory: {}", e)))?;
        
        let data_file = self.get_data_file(job_id, fragment_id, &format);
        
        // Write data based on format
        let size_bytes = match &format {
            StagingFormat::Json => {
                // Write JSON data
                let json_str = serde_json::to_string(data)?;
                let bytes = json_str.as_bytes();
                
                let mut file = async_fs::File::create(&data_file)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to create file: {}", e)))?;
                
                file.write_all(bytes)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to write data: {}", e)))?;
                
                bytes.len()
            }
            StagingFormat::Csv => {
                // Write CSV data
                let csv_str = data.to_csv()?;
                let bytes = csv_str.as_bytes();
                
                let mut file = async_fs::File::create(&data_file)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to create file: {}", e)))?;
                
                file.write_all(bytes)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to write data: {}", e)))?;
                
                bytes.len()
            }
            StagingFormat::Parquet | StagingFormat::Arrow => {
                // For now, store as JSON and convert on read
                // In production, would use arrow/parquet writers
                let json_str = serde_json::to_string(data)?;
                let bytes = json_str.as_bytes();
                
                let mut file = async_fs::File::create(&data_file)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to create file: {}", e)))?;
                
                file.write_all(bytes)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to write data: {}", e)))?;
                
                bytes.len()
            }
        };
        
        let location = StagingLocation {
            backend: "local".to_string(),
            path: data_file.to_string_lossy().to_string(),
            format,
            created_at: Utc::now(),
            size_bytes: Some(size_bytes),
        };
        
        info!(
            "Wrote fragment {}/{} to {} ({} bytes)",
            job_id, fragment_id, location.path, size_bytes
        );
        
        Ok(location)
    }
    
    async fn read_fragment(&self, location: &StagingLocation) -> Result<QueryData> {
        let path = PathBuf::from(&location.path);
        
        let data = async_fs::read(&path)
            .await
            .map_err(|e| DfxError::Internal(format!("Failed to read fragment: {}", e)))?;
        
        // Parse based on format
        match location.format {
            StagingFormat::Json | StagingFormat::Parquet | StagingFormat::Arrow => {
                // For now, all stored as JSON
                let json_str = String::from_utf8(data)
                    .map_err(|e| DfxError::Internal(format!("Invalid UTF-8: {}", e)))?;
                
                serde_json::from_str(&json_str)
                    .map_err(|e| DfxError::Internal(format!("Failed to parse JSON: {}", e)))
            }
            StagingFormat::Csv => {
                // Parse CSV back to QueryData
                let csv_str = String::from_utf8(data)
                    .map_err(|e| DfxError::Internal(format!("Invalid UTF-8: {}", e)))?;
                
                // Simple CSV parsing - in production use a proper CSV library
                QueryData::from_csv(&csv_str)
            }
        }
    }
    
    async fn list_fragments(&self, job_id: &str) -> Result<Vec<StagingLocation>> {
        let job_dir = self.base_path.join(job_id);
        
        if !job_dir.exists() {
            return Ok(vec![]);
        }
        
        let mut locations = Vec::new();
        
        let mut entries = async_fs::read_dir(&job_dir)
            .await
            .map_err(|e| DfxError::Internal(format!("Failed to read directory: {}", e)))?;
        
        while let Some(entry) = entries.next_entry().await
            .map_err(|e| DfxError::Internal(format!("Failed to read entry: {}", e)))?
        {
            let path = entry.path();
            if path.is_dir() {
                // Look for data files in fragment directory
                for ext in &["parquet", "csv", "json", "arrow"] {
                    let data_file = path.join(format!("data.{}", ext));
                    if data_file.exists() {
                        let metadata = async_fs::metadata(&data_file)
                            .await
                            .map_err(|e| DfxError::Internal(format!("Failed to get metadata: {}", e)))?;
                        
                        let format = match *ext {
                            "parquet" => StagingFormat::Parquet,
                            "csv" => StagingFormat::Csv,
                            "json" => StagingFormat::Json,
                            "arrow" => StagingFormat::Arrow,
                            _ => continue,
                        };
                        
                        locations.push(StagingLocation {
                            backend: "local".to_string(),
                            path: data_file.to_string_lossy().to_string(),
                            format,
                            created_at: Utc::now(), // Would need to get from file metadata
                            size_bytes: Some(metadata.len() as usize),
                        });
                        
                        break;
                    }
                }
            }
        }
        
        Ok(locations)
    }
    
    async fn cleanup_job(&self, job_id: &str) -> Result<()> {
        let job_dir = self.base_path.join(job_id);
        
        if job_dir.exists() {
            async_fs::remove_dir_all(&job_dir)
                .await
                .map_err(|e| DfxError::Internal(format!("Failed to cleanup job: {}", e)))?;
            
            info!("Cleaned up staging data for job {}", job_id);
        }
        
        Ok(())
    }
    
    async fn cleanup_fragment(&self, location: &StagingLocation) -> Result<()> {
        let path = PathBuf::from(&location.path);
        
        if path.exists() {
            // Remove the fragment directory
            if let Some(parent) = path.parent() {
                async_fs::remove_dir_all(parent)
                    .await
                    .map_err(|e| DfxError::Internal(format!("Failed to cleanup fragment: {}", e)))?;
                
                debug!("Cleaned up fragment at {}", location.path);
            }
        }
        
        Ok(())
    }
    
    async fn get_stats(&self, location: &StagingLocation) -> Result<StagingStats> {
        let path = PathBuf::from(&location.path);
        
        let metadata = async_fs::metadata(&path)
            .await
            .map_err(|e| DfxError::Internal(format!("Failed to get file stats: {}", e)))?;
        
        Ok(StagingStats {
            size_bytes: metadata.len() as usize,
            row_count: None, // Would need to read file to get row count
            created_at: location.created_at,
            last_accessed: None,
        })
    }
}

impl QueryData {
    fn to_csv(&self) -> Result<String> {
        match self {
            QueryData::Csv(csv) => Ok(csv.clone()),
            QueryData::Json(rows) => {
                // Convert JSON to CSV
                let mut csv = String::new();
                
                // Write headers from first row
                if let Some(first_row) = rows.first() {
                    if let Some(obj) = first_row.as_object() {
                        let headers: Vec<String> = obj.keys().cloned().collect();
                        csv.push_str(&headers.join(","));
                        csv.push('\n');
                        
                        // Write rows
                        for row in rows {
                            if let Some(obj) = row.as_object() {
                                let values: Vec<String> = headers
                                    .iter()
                                    .map(|h| {
                                        obj.get(h)
                                            .map(|v| v.to_string())
                                            .unwrap_or_else(|| "".to_string())
                                    })
                                    .collect();
                                
                                csv.push_str(&values.join(","));
                                csv.push('\n');
                            }
                        }
                    }
                }
                
                Ok(csv)
            }
            QueryData::Arrow(_) => {
                Err(DfxError::Internal("Cannot convert Arrow to CSV yet".to_string()))
            }
        }
    }
    
    fn from_csv(csv: &str) -> Result<Self> {
        // For now, just store as CSV string
        Ok(QueryData::Csv(csv.to_string()))
    }
}