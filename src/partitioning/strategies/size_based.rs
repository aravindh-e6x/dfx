use super::super::{
    PartitionStrategy, PartitionDecision, FragmentSpec, FilterPredicate, MergeStrategy
};
use super::{estimate_data_size, estimate_row_count, has_aggregation, extract_group_by_columns};
use crate::error::Result;
use async_trait::async_trait;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use std::any::Any;
use std::sync::Arc;
use tracing::info;

pub struct SizeBasedStrategy {
    min_size_bytes: usize,
    target_fragment_size: usize,
}

impl SizeBasedStrategy {
    pub fn new() -> Self {
        Self {
            min_size_bytes: 100 * 1024 * 1024,    // 100MB minimum
            target_fragment_size: 500 * 1024 * 1024, // 500MB target per fragment
        }
    }
    
    pub fn with_sizes(min_size_bytes: usize, target_fragment_size: usize) -> Self {
        Self {
            min_size_bytes,
            target_fragment_size,
        }
    }
}

#[async_trait]
impl PartitionStrategy for SizeBasedStrategy {
    fn name(&self) -> &str {
        "size_based"
    }
    
    async fn can_partition(&self, plan: &LogicalPlan) -> Result<bool> {
        // Can partition if it's a scan or has aggregation
        Ok(matches!(plan, LogicalPlan::TableScan(_)) || has_aggregation(plan))
    }
    
    async fn partition(
        &self,
        plan: &LogicalPlan,
        physical_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<PartitionDecision>> {
        // Estimate data size
        let estimated_size = estimate_data_size(physical_plan).await;
        let estimated_rows = estimate_row_count(physical_plan).await;
        
        // Check if data is large enough to partition
        if let Some(size) = estimated_size {
            if size < self.min_size_bytes {
                info!(
                    "Data size {}MB below minimum {}MB, skipping partitioning",
                    size / (1024 * 1024),
                    self.min_size_bytes / (1024 * 1024)
                );
                return Ok(None);
            }
            
            // Calculate number of fragments
            let num_fragments = ((size + self.target_fragment_size - 1) / self.target_fragment_size)
                .min(10); // Cap at 10 fragments
            
            if num_fragments <= 1 {
                return Ok(None);
            }
            
            let rows_per_fragment = estimated_rows.map(|r| r / num_fragments);
            let bytes_per_fragment = size / num_fragments;
            
            // Create fragments using row number ranges
            let mut fragments = Vec::new();
            for i in 0..num_fragments {
                let fragment_id = format!("fragment_{:04}", i);
                
                // Use modulo hashing for distribution
                let filter = FilterPredicate::Hash {
                    columns: vec!["ROW_NUMBER() OVER ()".to_string()],
                    bucket: i,
                    total_buckets: num_fragments,
                };
                
                fragments.push(FragmentSpec {
                    id: fragment_id,
                    filters: vec![filter],
                    partition_keys: Default::default(),
                    estimated_rows: rows_per_fragment,
                    estimated_bytes: Some(bytes_per_fragment),
                });
            }
            
            // Determine merge strategy
            let merge_strategy = if has_aggregation(plan) {
                let group_by = extract_group_by_columns(plan);
                MergeStrategy::Aggregate {
                    group_by,
                    aggregates: vec![], // Will be filled by splitter
                }
            } else {
                MergeStrategy::Union
            };
            
            let decision = PartitionDecision {
                strategy_name: self.name().to_string(),
                fragments,
                merge_strategy,
                estimated_speedup: num_fragments as f64 * 0.7, // Conservative estimate
            };
            
            info!(
                "Size-based partitioning: {} fragments of ~{}MB each",
                num_fragments,
                bytes_per_fragment / (1024 * 1024)
            );
            
            Ok(Some(decision))
        } else {
            // No size statistics available
            Ok(None)
        }
    }
    
    fn priority(&self) -> i32 {
        10 // Low priority, use as fallback
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
}