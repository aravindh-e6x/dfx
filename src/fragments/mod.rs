use crate::error::Result;
use crate::partitioning::{PartitionDecision, FragmentSpec};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use dashmap::DashMap;
use uuid::Uuid;

pub mod coordinator;
pub mod scheduler;
pub mod merger;

/// Fragment execution status
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum FragmentStatus {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

/// Fragment metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FragmentMetadata {
    pub id: String,
    pub job_id: String,
    pub fragment_spec: FragmentSpec,
    pub status: FragmentStatus,
    pub sql: String,
    pub staging_location: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
    pub statistics: Option<FragmentStatistics>,
    pub retry_count: usize,
}

/// Statistics about fragment execution
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FragmentStatistics {
    pub rows_produced: usize,
    pub bytes_produced: usize,
    pub execution_time_ms: u64,
    pub cpu_time_ms: Option<u64>,
    pub memory_used_bytes: Option<usize>,
}

/// Distributed job that consists of multiple fragments
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DistributedJob {
    pub id: String,
    pub original_sql: String,
    pub partition_decision: PartitionDecision,
    pub fragments: Vec<String>, // Fragment IDs
    pub merge_job_id: Option<String>,
    pub status: JobStatus,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub staging_base: String,
    pub result_location: Option<String>,
    pub total_rows: Option<usize>,
    pub total_bytes: Option<usize>,
}

/// Overall job status
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum JobStatus {
    Initializing,
    Running,
    Merging,
    Completed,
    Failed,
    Cancelled,
}

impl DistributedJob {
    pub fn new(
        original_sql: String,
        partition_decision: PartitionDecision,
        staging_base: String,
    ) -> Self {
        let id = Uuid::new_v4().to_string();
        let fragments = partition_decision
            .fragments
            .iter()
            .map(|f| format!("{}_{}", id, f.id))
            .collect();
        
        Self {
            id,
            original_sql,
            partition_decision,
            fragments,
            merge_job_id: None,
            status: JobStatus::Initializing,
            created_at: Utc::now(),
            completed_at: None,
            staging_base,
            result_location: None,
            total_rows: None,
            total_bytes: None,
        }
    }
    
    /// Check if all fragments are complete
    pub fn all_fragments_complete(&self, fragment_statuses: &HashMap<String, FragmentStatus>) -> bool {
        self.fragments.iter().all(|fid| {
            fragment_statuses
                .get(fid)
                .map(|s| *s == FragmentStatus::Completed)
                .unwrap_or(false)
        })
    }
    
    /// Check if any fragment failed
    pub fn any_fragment_failed(&self, fragment_statuses: &HashMap<String, FragmentStatus>) -> bool {
        self.fragments.iter().any(|fid| {
            fragment_statuses
                .get(fid)
                .map(|s| *s == FragmentStatus::Failed)
                .unwrap_or(false)
        })
    }
}

/// Fragment lifecycle manager
pub struct FragmentManager {
    fragments: Arc<DashMap<String, FragmentMetadata>>,
    jobs: Arc<DashMap<String, DistributedJob>>,
}

impl FragmentManager {
    pub fn new() -> Self {
        Self {
            fragments: Arc::new(DashMap::new()),
            jobs: Arc::new(DashMap::new()),
        }
    }
    
    /// Register a new distributed job
    pub fn register_job(&self, job: DistributedJob) -> String {
        let job_id = job.id.clone();
        self.jobs.insert(job_id.clone(), job);
        job_id
    }
    
    /// Register a fragment
    pub fn register_fragment(&self, fragment: FragmentMetadata) {
        self.fragments.insert(fragment.id.clone(), fragment);
    }
    
    /// Update fragment status
    pub fn update_fragment_status(&self, fragment_id: &str, status: FragmentStatus) -> Result<()> {
        if let Some(mut fragment) = self.fragments.get_mut(fragment_id) {
            fragment.status = status.clone();
            
            match status {
                FragmentStatus::Running => {
                    fragment.started_at = Some(Utc::now());
                }
                FragmentStatus::Completed | FragmentStatus::Failed => {
                    fragment.completed_at = Some(Utc::now());
                }
                _ => {}
            }
            
            Ok(())
        } else {
            Err(crate::error::DfxError::Internal(
                format!("Fragment {} not found", fragment_id)
            ))
        }
    }
    
    /// Update fragment statistics
    pub fn update_fragment_statistics(
        &self,
        fragment_id: &str,
        stats: FragmentStatistics,
    ) -> Result<()> {
        if let Some(mut fragment) = self.fragments.get_mut(fragment_id) {
            fragment.statistics = Some(stats);
            Ok(())
        } else {
            Err(crate::error::DfxError::Internal(
                format!("Fragment {} not found", fragment_id)
            ))
        }
    }
    
    /// Get fragment metadata
    pub fn get_fragment(&self, fragment_id: &str) -> Option<FragmentMetadata> {
        self.fragments.get(fragment_id).map(|f| f.clone())
    }
    
    /// Get job status
    pub fn get_job(&self, job_id: &str) -> Option<DistributedJob> {
        self.jobs.get(job_id).map(|j| j.clone())
    }
    
    /// Update job status
    pub fn update_job_status(&self, job_id: &str, status: JobStatus) -> Result<()> {
        if let Some(mut job) = self.jobs.get_mut(job_id) {
            job.status = status.clone();
            
            if status == JobStatus::Completed {
                job.completed_at = Some(Utc::now());
            }
            
            Ok(())
        } else {
            Err(crate::error::DfxError::Internal(
                format!("Job {} not found", job_id)
            ))
        }
    }
    
    /// Get all fragments for a job
    pub fn get_job_fragments(&self, job_id: &str) -> Vec<FragmentMetadata> {
        if let Some(job) = self.jobs.get(job_id) {
            job.fragments
                .iter()
                .filter_map(|fid| self.get_fragment(fid))
                .collect()
        } else {
            vec![]
        }
    }
    
    /// Check if job is ready for merging
    pub fn is_job_ready_for_merge(&self, job_id: &str) -> bool {
        if let Some(job) = self.jobs.get(job_id) {
            let fragment_statuses: HashMap<String, FragmentStatus> = job
                .fragments
                .iter()
                .filter_map(|fid| {
                    self.fragments
                        .get(fid)
                        .map(|f| (fid.clone(), f.status.clone()))
                })
                .collect();
            
            job.all_fragments_complete(&fragment_statuses)
        } else {
            false
        }
    }
    
    /// Clean up completed job data
    pub async fn cleanup_job(&self, job_id: &str, keep_results: bool) -> Result<()> {
        if let Some(job) = self.jobs.get(job_id) {
            // Remove fragments
            for fragment_id in &job.fragments {
                self.fragments.remove(fragment_id);
            }
            
            // TODO: Clean up staging files if !keep_results
            
            // Remove job
            self.jobs.remove(job_id);
        }
        
        Ok(())
    }
    
    /// Get statistics for a job
    pub fn get_job_statistics(&self, job_id: &str) -> JobStatistics {
        let fragments = self.get_job_fragments(job_id);
        
        let total_rows: usize = fragments
            .iter()
            .filter_map(|f| f.statistics.as_ref().map(|s| s.rows_produced))
            .sum();
        
        let total_bytes: usize = fragments
            .iter()
            .filter_map(|f| f.statistics.as_ref().map(|s| s.bytes_produced))
            .sum();
        
        let total_time_ms: u64 = fragments
            .iter()
            .filter_map(|f| f.statistics.as_ref().map(|s| s.execution_time_ms))
            .sum();
        
        let completed_fragments = fragments
            .iter()
            .filter(|f| f.status == FragmentStatus::Completed)
            .count();
        
        JobStatistics {
            total_fragments: fragments.len(),
            completed_fragments,
            failed_fragments: fragments
                .iter()
                .filter(|f| f.status == FragmentStatus::Failed)
                .count(),
            total_rows,
            total_bytes,
            total_execution_time_ms: total_time_ms,
        }
    }
}

/// Job execution statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobStatistics {
    pub total_fragments: usize,
    pub completed_fragments: usize,
    pub failed_fragments: usize,
    pub total_rows: usize,
    pub total_bytes: usize,
    pub total_execution_time_ms: u64,
}

impl Default for FragmentManager {
    fn default() -> Self {
        Self::new()
    }
}