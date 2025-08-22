use super::super::{
    PartitionStrategy, PartitionDecision, FragmentSpec, FilterPredicate, 
    MergeStrategy, AggregateFunction
};
use super::{has_aggregation, extract_group_by_columns};
use crate::error::Result;
use async_trait::async_trait;
use datafusion::logical_expr::{LogicalPlan, Expr};
use datafusion::physical_plan::ExecutionPlan;
use std::any::Any;
use std::sync::Arc;
use tracing::info;

pub struct HashBasedStrategy {
    default_partitions: usize,
}

impl HashBasedStrategy {
    pub fn new() -> Self {
        Self {
            default_partitions: 8,
        }
    }
    
    pub fn with_partitions(partitions: usize) -> Self {
        Self {
            default_partitions: partitions,
        }
    }
    
    fn extract_aggregate_functions(&self, plan: &LogicalPlan) -> Vec<AggregateFunction> {
        match plan {
            LogicalPlan::Aggregate(agg) => {
                agg.aggr_expr
                    .iter()
                    .enumerate()
                    .map(|(i, expr)| {
                        let expr_str = expr.to_string();
                        // Parse aggregate function (simplified)
                        let function = if expr_str.contains("SUM") {
                            "SUM"
                        } else if expr_str.contains("COUNT") {
                            "COUNT"
                        } else if expr_str.contains("AVG") {
                            "AVG"
                        } else if expr_str.contains("MIN") {
                            "MIN"
                        } else if expr_str.contains("MAX") {
                            "MAX"
                        } else {
                            "SUM" // Default
                        };
                        
                        AggregateFunction {
                            function: function.to_string(),
                            column: format!("partial_agg_{}", i),
                            alias: format!("agg_{}", i),
                        }
                    })
                    .collect()
            }
            _ => {
                // Recursively search for aggregates
                let inputs = plan.inputs();
                for input in inputs {
                    let funcs = self.extract_aggregate_functions(input);
                    if !funcs.is_empty() {
                        return funcs;
                    }
                }
                vec![]
            }
        }
    }
}

#[async_trait]
impl PartitionStrategy for HashBasedStrategy {
    fn name(&self) -> &str {
        "hash_based"
    }
    
    async fn can_partition(&self, plan: &LogicalPlan) -> Result<bool> {
        // Best for queries with GROUP BY
        Ok(has_aggregation(plan) && !extract_group_by_columns(plan).is_empty())
    }
    
    async fn partition(
        &self,
        plan: &LogicalPlan,
        physical_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<PartitionDecision>> {
        let group_by_columns = extract_group_by_columns(plan);
        
        if group_by_columns.is_empty() {
            return Ok(None);
        }
        
        let num_partitions = self.default_partitions;
        let mut fragments = Vec::new();
        
        // Create hash-partitioned fragments
        for i in 0..num_partitions {
            let fragment_id = format!("fragment_{:04}", i);
            
            let filter = FilterPredicate::Hash {
                columns: group_by_columns.clone(),
                bucket: i,
                total_buckets: num_partitions,
            };
            
            fragments.push(FragmentSpec {
                id: fragment_id,
                filters: vec![filter],
                partition_keys: Default::default(),
                estimated_rows: None,
                estimated_bytes: None,
            });
        }
        
        // Extract aggregate functions for merge
        let aggregates = self.extract_aggregate_functions(plan);
        
        let merge_strategy = MergeStrategy::Aggregate {
            group_by: group_by_columns.clone(),
            aggregates,
        };
        
        let decision = PartitionDecision {
            strategy_name: self.name().to_string(),
            fragments,
            merge_strategy,
            estimated_speedup: num_partitions as f64 * 0.8,
        };
        
        info!(
            "Hash-based partitioning: {} partitions on columns {:?}",
            num_partitions, group_by_columns
        );
        
        Ok(Some(decision))
    }
    
    fn priority(&self) -> i32 {
        50 // Higher priority for GROUP BY queries
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
}