mod size_based;
mod hash_based;
mod time_range;
mod custom_rules;

pub use size_based::SizeBasedStrategy;
pub use hash_based::HashBasedStrategy;
pub use time_range::TimeRangeStrategy;
pub use custom_rules::{CustomRuleStrategy, RuleCondition, PartitionAction};

use super::{PartitionDecision, FragmentSpec, FilterPredicate};
use datafusion::logical_expr::{LogicalPlan, Expr};
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// Helper function to extract table name from logical plan
pub fn extract_table_name(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(scan) => Some(scan.table_name.to_string()),
        LogicalPlan::Filter(filter) => extract_table_name(&filter.input),
        LogicalPlan::Projection(proj) => extract_table_name(&proj.input),
        LogicalPlan::Aggregate(agg) => extract_table_name(&agg.input),
        LogicalPlan::Sort(sort) => extract_table_name(&sort.input),
        LogicalPlan::Join(join) => {
            // For joins, get the first table
            extract_table_name(&join.left)
        }
        _ => {
            // Recursively check inputs
            let inputs = plan.inputs();
            if !inputs.is_empty() {
                extract_table_name(inputs[0])
            } else {
                None
            }
        }
    }
}

/// Helper function to check if plan has aggregation
pub fn has_aggregation(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(_) => true,
        _ => {
            let inputs = plan.inputs();
            inputs.iter().any(|input| has_aggregation(input))
        }
    }
}

/// Helper function to check if plan has join
pub fn has_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join(_) => true,
        _ => {
            let inputs = plan.inputs();
            inputs.iter().any(|input| has_join(input))
        }
    }
}

/// Helper function to extract GROUP BY columns
pub fn extract_group_by_columns(plan: &LogicalPlan) -> Vec<String> {
    match plan {
        LogicalPlan::Aggregate(agg) => {
            agg.group_expr
                .iter()
                .map(|expr| expr.to_string())
                .collect()
        }
        _ => {
            let inputs = plan.inputs();
            for input in inputs {
                let cols = extract_group_by_columns(input);
                if !cols.is_empty() {
                    return cols;
                }
            }
            vec![]
        }
    }
}

/// Helper function to find time columns in the plan
pub fn find_time_columns(plan: &LogicalPlan) -> Vec<String> {
    let mut time_columns = vec![];
    
    // Common time column patterns
    let time_patterns = vec![
        "date", "time", "timestamp", "created_at", "updated_at",
        "modified_at", "event_time", "process_time", "ts"
    ];
    
    // Get schema from the plan
    let schema = plan.schema();
    for field in schema.fields() {
        let name_lower = field.name().to_lowercase();
        for pattern in &time_patterns {
            if name_lower.contains(pattern) {
                time_columns.push(field.name().to_string());
                break;
            }
        }
    }
    
    time_columns
}

/// Helper to estimate data size from physical plan
pub async fn estimate_data_size(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    // Try to get statistics from the plan
    let stats = plan.statistics();
    stats.total_byte_size
}

/// Helper to estimate row count from physical plan
pub async fn estimate_row_count(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    // Try to get statistics from the plan
    let stats = plan.statistics();
    stats.num_rows
}