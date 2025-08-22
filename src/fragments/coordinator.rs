use super::{FragmentManager, FragmentMetadata, FragmentStatus, DistributedJob, JobStatus};
use crate::engine::QueryEngine;
use crate::error::Result;
use crate::models::{QueryData, ResponseFormat};
use crate::partitioning::{PartitionDecision, PartitionConfig};
use crate::partitioning::analyzer::QueryAnalyzer;
use crate::partitioning::splitter::{QuerySplitter, FragmentQuery};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{info, warn, error};

/// Coordinates the execution of distributed queries
pub struct FragmentCoordinator {
    fragment_manager: Arc<FragmentManager>,
    query_engine: Arc<QueryEngine>,
    query_analyzer: Arc<QueryAnalyzer>,
    query_splitter: Arc<QuerySplitter>,
}

impl FragmentCoordinator {
    pub fn new(
        fragment_manager: Arc<FragmentManager>,
        query_engine: Arc<QueryEngine>,
        query_analyzer: Arc<QueryAnalyzer>,
    ) -> Self {
        Self {
            fragment_manager,
            query_engine,
            query_analyzer,
            query_splitter: Arc::new(QuerySplitter::new()),
        }
    }
    
    /// Execute a distributed query
    pub async fn execute_distributed_query(
        &self,
        sql: &str,
        partition_config: PartitionConfig,
        staging_base: String,
    ) -> Result<String> {
        // Analyze query for partitioning
        let ctx = self.query_engine.create_context();
        let partition_decision = self.query_analyzer
            .analyze(&ctx, sql, &partition_config)
            .await?;
        
        if let Some(decision) = partition_decision {
            info!("Executing distributed query with {} fragments", decision.fragments.len());
            self.execute_with_partitions(sql, decision, staging_base).await
        } else {
            info!("No partitioning needed, executing as single query");
            self.execute_single_query(sql).await
        }
    }
    
    /// Execute query without partitioning
    async fn execute_single_query(&self, sql: &str) -> Result<String> {
        let (data, _metadata) = self.query_engine
            .execute_query(sql, ResponseFormat::Json, 300, 1000000)
            .await?;
        
        // Return job ID (in this case, we create a simple job)
        Ok(format!("single_{}", uuid::Uuid::new_v4()))
    }
    
    /// Execute query with partitions
    async fn execute_with_partitions(
        &self,
        original_sql: &str,
        decision: PartitionDecision,
        staging_base: String,
    ) -> Result<String> {
        // Create distributed job
        let job = DistributedJob::new(
            original_sql.to_string(),
            decision.clone(),
            staging_base.clone(),
        );
        
        let job_id = job.id.clone();
        self.fragment_manager.register_job(job);
        
        // Split query into fragments
        let fragment_queries = self.query_splitter
            .split_query(original_sql, &decision)?;
        
        // Create and register fragments
        for (i, frag_query) in fragment_queries.iter().enumerate() {
            let fragment = FragmentMetadata {
                id: format!("{}_{}", job_id, frag_query.fragment_id),
                job_id: job_id.clone(),
                fragment_spec: decision.fragments[i].clone(),
                status: FragmentStatus::Queued,
                sql: frag_query.sql.clone(),
                staging_location: Some(format!("{}/{}/fragment_{:04}/", 
                    staging_base, job_id, i)),
                created_at: chrono::Utc::now(),
                started_at: None,
                completed_at: None,
                error: None,
                statistics: None,
                retry_count: 0,
            };
            
            self.fragment_manager.register_fragment(fragment);
        }
        
        // Start fragment execution
        self.fragment_manager.update_job_status(&job_id, JobStatus::Running)?;
        
        // Launch fragment execution tasks
        let coordinator = self.clone();
        let job_id_clone = job_id.clone();
        tokio::spawn(async move {
            if let Err(e) = coordinator.execute_fragments(job_id_clone).await {
                error!("Fragment execution failed: {}", e);
            }
        });
        
        Ok(job_id)
    }
    
    /// Execute all fragments for a job
    async fn execute_fragments(&self, job_id: String) -> Result<()> {
        let job = self.fragment_manager.get_job(&job_id)
            .ok_or_else(|| crate::error::DfxError::Internal(
                format!("Job {} not found", job_id)
            ))?;
        
        // Create a channel for fragment completion notifications
        let (tx, mut rx) = mpsc::channel(job.fragments.len());
        
        // Launch fragment execution tasks
        for fragment_id in &job.fragments {
            let fragment = self.fragment_manager.get_fragment(fragment_id)
                .ok_or_else(|| crate::error::DfxError::Internal(
                    format!("Fragment {} not found", fragment_id)
                ))?;
            
            let coordinator = self.clone();
            let tx = tx.clone();
            let frag_id = fragment_id.clone();
            
            tokio::spawn(async move {
                let result = coordinator.execute_single_fragment(frag_id.clone()).await;
                let _ = tx.send((frag_id, result)).await;
            });
        }
        
        // Drop the original sender so the channel closes when all tasks complete
        drop(tx);
        
        // Wait for all fragments to complete
        let mut failed_fragments = Vec::new();
        while let Some((fragment_id, result)) = rx.recv().await {
            match result {
                Ok(_) => {
                    info!("Fragment {} completed successfully", fragment_id);
                }
                Err(e) => {
                    error!("Fragment {} failed: {}", fragment_id, e);
                    failed_fragments.push(fragment_id);
                }
            }
        }
        
        // Check if all fragments succeeded
        if !failed_fragments.is_empty() {
            self.fragment_manager.update_job_status(&job_id, JobStatus::Failed)?;
            return Err(crate::error::DfxError::Internal(
                format!("Fragments failed: {:?}", failed_fragments)
            ));
        }
        
        // All fragments complete, start merge
        self.fragment_manager.update_job_status(&job_id, JobStatus::Merging)?;
        self.execute_merge(&job_id).await?;
        
        Ok(())
    }
    
    /// Execute a single fragment
    async fn execute_single_fragment(&self, fragment_id: String) -> Result<()> {
        // Update status to running
        self.fragment_manager.update_fragment_status(&fragment_id, FragmentStatus::Running)?;
        
        let fragment = self.fragment_manager.get_fragment(&fragment_id)
            .ok_or_else(|| crate::error::DfxError::Internal(
                format!("Fragment {} not found", fragment_id)
            ))?;
        
        let start_time = std::time::Instant::now();
        
        // Execute fragment SQL
        match self.query_engine
            .execute_query(&fragment.sql, ResponseFormat::Parquet, 300, 10000000)
            .await
        {
            Ok((data, metadata)) => {
                // Write results to staging
                if let Some(staging_location) = &fragment.staging_location {
                    // TODO: Actually write to staging area
                    info!("Would write fragment results to {}", staging_location);
                }
                
                // Update statistics
                let stats = super::FragmentStatistics {
                    rows_produced: metadata.row_count,
                    bytes_produced: 0, // TODO: Calculate actual bytes
                    execution_time_ms: start_time.elapsed().as_millis() as u64,
                    cpu_time_ms: None,
                    memory_used_bytes: None,
                };
                
                self.fragment_manager.update_fragment_statistics(&fragment_id, stats)?;
                self.fragment_manager.update_fragment_status(&fragment_id, FragmentStatus::Completed)?;
                
                Ok(())
            }
            Err(e) => {
                self.fragment_manager.update_fragment_status(&fragment_id, FragmentStatus::Failed)?;
                Err(e)
            }
        }
    }
    
    /// Execute merge query for completed fragments
    async fn execute_merge(&self, job_id: &str) -> Result<()> {
        let job = self.fragment_manager.get_job(job_id)
            .ok_or_else(|| crate::error::DfxError::Internal(
                format!("Job {} not found", job_id)
            ))?;
        
        // Generate merge query
        let staging_pattern = format!("{}/{}/**/data.parquet", job.staging_base, job_id);
        let merge_sql = self.query_splitter
            .generate_merge_query(&staging_pattern, &job.partition_decision.merge_strategy)?;
        
        info!("Executing merge query: {}", merge_sql);
        
        // Execute merge
        match self.query_engine
            .execute_query(&merge_sql, ResponseFormat::Parquet, 300, 10000000)
            .await
        {
            Ok((data, metadata)) => {
                // Update job with results
                self.fragment_manager.update_job_status(job_id, JobStatus::Completed)?;
                
                info!("Merge completed: {} rows", metadata.row_count);
                Ok(())
            }
            Err(e) => {
                self.fragment_manager.update_job_status(job_id, JobStatus::Failed)?;
                Err(e)
            }
        }
    }
}

impl Clone for FragmentCoordinator {
    fn clone(&self) -> Self {
        Self {
            fragment_manager: self.fragment_manager.clone(),
            query_engine: self.query_engine.clone(),
            query_analyzer: self.query_analyzer.clone(),
            query_splitter: self.query_splitter.clone(),
        }
    }
}