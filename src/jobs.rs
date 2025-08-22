use crate::error::Result;
use crate::models::{QueryData, QueryMetadata, QueryStatus};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone)]
pub struct QueryJob {
    pub id: Uuid,
    pub sql: String,
    pub status: QueryStatus,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub data: Option<QueryData>,
    pub metadata: Option<QueryMetadata>,
    pub error: Option<String>,
}

impl QueryJob {
    pub fn new(id: Uuid, sql: String) -> Self {
        Self {
            id,
            sql,
            status: QueryStatus::Queued,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
            data: None,
            metadata: None,
            error: None,
        }
    }

    pub fn start(&mut self) {
        self.status = QueryStatus::Running;
        self.started_at = Some(Utc::now());
    }

    pub fn complete(&mut self, data: QueryData, metadata: QueryMetadata) {
        self.status = QueryStatus::Completed;
        self.completed_at = Some(Utc::now());
        self.data = Some(data);
        self.metadata = Some(metadata);
    }

    pub fn fail(&mut self, error: String) {
        self.status = QueryStatus::Failed;
        self.completed_at = Some(Utc::now());
        self.error = Some(error);
    }
}

pub struct JobManager {
    jobs: Arc<DashMap<Uuid, QueryJob>>,
    max_jobs: usize,
    job_ttl_seconds: u64,
}

impl JobManager {
    pub fn new(max_jobs: usize, job_ttl_seconds: u64) -> Self {
        let manager = Self {
            jobs: Arc::new(DashMap::new()),
            max_jobs,
            job_ttl_seconds,
        };
        
        // Start cleanup task
        let jobs = manager.jobs.clone();
        let ttl = job_ttl_seconds;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;
                Self::cleanup_old_jobs(&jobs, ttl);
            }
        });
        
        manager
    }

    pub fn create_job(&self, sql: String) -> Result<Uuid> {
        // Check if we've hit the max jobs limit
        if self.jobs.len() >= self.max_jobs {
            return Err(crate::error::DfxError::Internal(
                "Maximum concurrent jobs limit reached".to_string(),
            ));
        }

        let job_id = Uuid::new_v4();
        let job = QueryJob::new(job_id, sql);
        self.jobs.insert(job_id, job);
        Ok(job_id)
    }

    pub fn get_job(&self, id: &Uuid) -> Option<QueryJob> {
        self.jobs.get(id).map(|entry| entry.clone())
    }

    pub fn update_job<F>(&self, id: &Uuid, updater: F) -> bool
    where
        F: FnOnce(&mut QueryJob),
    {
        if let Some(mut entry) = self.jobs.get_mut(id) {
            updater(&mut entry);
            true
        } else {
            false
        }
    }

    pub fn cancel_job(&self, id: &Uuid) -> bool {
        if let Some(mut entry) = self.jobs.get_mut(id) {
            // Mark as cancelled if still running
            if matches!(entry.status, QueryStatus::Running | QueryStatus::Queued) {
                entry.status = QueryStatus::Failed;
                entry.error = Some("Query cancelled by user".to_string());
                entry.completed_at = Some(Utc::now());
                true
            } else {
                false
            }
        } else {
            false
        }
    }

    pub fn list_jobs(&self) -> Vec<(Uuid, QueryStatus, DateTime<Utc>)> {
        self.jobs
            .iter()
            .map(|entry| (entry.id, entry.status.clone(), entry.created_at))
            .collect()
    }

    fn cleanup_old_jobs(jobs: &DashMap<Uuid, QueryJob>, ttl_seconds: u64) {
        let cutoff = Utc::now() - chrono::Duration::seconds(ttl_seconds as i64);
        
        jobs.retain(|_, job| {
            // Keep running jobs and recent jobs
            matches!(job.status, QueryStatus::Running | QueryStatus::Queued) 
                || job.created_at > cutoff
        });
    }
}