use super::super::{
    PartitionStrategy, PartitionDecision, FragmentSpec, FilterPredicate, MergeStrategy
};
use super::{find_time_columns, has_aggregation, extract_group_by_columns};
use crate::error::Result;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use std::any::Any;
use std::sync::Arc;
use tracing::info;

pub struct TimeRangeStrategy {
    interval_days: i64,
    max_partitions: usize,
}

impl TimeRangeStrategy {
    pub fn new() -> Self {
        Self {
            interval_days: 7,  // Weekly partitions by default
            max_partitions: 12, // Max 12 partitions (e.g., 3 months of weekly data)
        }
    }
    
    pub fn with_interval(interval_days: i64) -> Self {
        Self {
            interval_days,
            max_partitions: 12,
        }
    }
    
    fn extract_time_range(&self, plan: &LogicalPlan) -> Option<(String, DateTime<Utc>, DateTime<Utc>)> {
        // This is a simplified version - in production, you'd parse the filter expressions
        // to find actual time ranges
        
        // For now, use a default range of last 3 months
        let end = Utc::now();
        let start = end - Duration::days(90);
        
        // Find time column
        let time_columns = find_time_columns(plan);
        if let Some(time_col) = time_columns.first() {
            Some((time_col.clone(), start, end))
        } else {
            None
        }
    }
}

#[async_trait]
impl PartitionStrategy for TimeRangeStrategy {
    fn name(&self) -> &str {
        "time_range"
    }
    
    async fn can_partition(&self, plan: &LogicalPlan) -> Result<bool> {
        // Can partition if there's a time column
        Ok(!find_time_columns(plan).is_empty())
    }
    
    async fn partition(
        &self,
        plan: &LogicalPlan,
        _physical_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<PartitionDecision>> {
        let time_range = self.extract_time_range(plan);
        
        if let Some((time_column, start, end)) = time_range {
            let duration = end - start;
            let interval = Duration::days(self.interval_days);
            let num_partitions = ((duration.num_days() / self.interval_days) as usize + 1)
                .min(self.max_partitions);
            
            if num_partitions <= 1 {
                return Ok(None);
            }
            
            let mut fragments = Vec::new();
            let mut current = start;
            
            for i in 0..num_partitions {
                let fragment_id = format!("fragment_{:04}", i);
                let next = (current + interval).min(end);
                
                let filter = FilterPredicate::Range {
                    column: time_column.clone(),
                    min: Some(current.to_rfc3339()),
                    max: Some(next.to_rfc3339()),
                };
                
                fragments.push(FragmentSpec {
                    id: fragment_id,
                    filters: vec![filter],
                    partition_keys: Default::default(),
                    estimated_rows: None,
                    estimated_bytes: None,
                });
                
                current = next;
                if current >= end {
                    break;
                }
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
                estimated_speedup: num_partitions as f64 * 0.75,
            };
            
            info!(
                "Time-range partitioning: {} partitions on column '{}' with {} day intervals",
                num_partitions, time_column, self.interval_days
            );
            
            Ok(Some(decision))
        } else {
            Ok(None)
        }
    }
    
    fn priority(&self) -> i32 {
        30 // Medium priority
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
}