use super::super::{
    PartitionStrategy, PartitionDecision, FragmentSpec, FilterPredicate, MergeStrategy
};
use super::{extract_table_name, has_aggregation, has_join, find_time_columns};
use crate::error::Result;
use async_trait::async_trait;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::sync::Arc;
use tracing::info;

/// Rule condition for triggering partitioning
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuleCondition {
    TableSize { min_bytes: usize },
    TableName { pattern: String },
    QueryPattern { pattern: String },
    HasAggregation,
    HasJoin { min_tables: usize },
    HasTimeColumn { columns: Vec<String> },
    And(Vec<RuleCondition>),
    Or(Vec<RuleCondition>),
    Not(Box<RuleCondition>),
}

/// Action to take when rule matches
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PartitionAction {
    SplitByRange {
        column: String,
        buckets: usize,
    },
    SplitByHash {
        columns: Vec<String>,
        partitions: usize,
    },
    SplitByTime {
        column: String,
        interval_days: i64,
    },
    SplitBySize {
        target_bytes: usize,
    },
    SplitByModulo {
        column: String,
        divisor: usize,
    },
}

/// A partitioning rule
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionRule {
    pub name: String,
    pub priority: i32,
    pub condition: RuleCondition,
    pub action: PartitionAction,
}

pub struct CustomRuleStrategy {
    rules: Vec<PartitionRule>,
}

impl CustomRuleStrategy {
    pub fn new() -> Self {
        Self {
            rules: vec![],
        }
    }
    
    pub fn with_rules(rules: Vec<PartitionRule>) -> Self {
        Self { rules }
    }
    
    pub fn add_rule(&mut self, rule: PartitionRule) {
        self.rules.push(rule);
        // Sort by priority (highest first)
        self.rules.sort_by_key(|r| -r.priority);
    }
    
    fn evaluate_condition(&self, condition: &RuleCondition, plan: &LogicalPlan) -> bool {
        match condition {
            RuleCondition::TableSize { min_bytes: _ } => {
                // Would need physical plan stats for this
                false // Conservative default
            }
            RuleCondition::TableName { pattern } => {
                if let Some(table_name) = extract_table_name(plan) {
                    table_name.contains(pattern)
                } else {
                    false
                }
            }
            RuleCondition::QueryPattern { pattern } => {
                let query_str = format!("{:?}", plan);
                query_str.contains(pattern)
            }
            RuleCondition::HasAggregation => has_aggregation(plan),
            RuleCondition::HasJoin { min_tables } => {
                has_join(plan) && *min_tables >= 2 // Simplified check
            }
            RuleCondition::HasTimeColumn { columns } => {
                let time_cols = find_time_columns(plan);
                columns.iter().any(|c| time_cols.contains(c))
            }
            RuleCondition::And(conditions) => {
                conditions.iter().all(|c| self.evaluate_condition(c, plan))
            }
            RuleCondition::Or(conditions) => {
                conditions.iter().any(|c| self.evaluate_condition(c, plan))
            }
            RuleCondition::Not(condition) => {
                !self.evaluate_condition(condition, plan)
            }
        }
    }
    
    fn apply_action(&self, action: &PartitionAction, plan: &LogicalPlan) -> Option<PartitionDecision> {
        match action {
            PartitionAction::SplitByHash { columns, partitions } => {
                let mut fragments = Vec::new();
                for i in 0..*partitions {
                    fragments.push(FragmentSpec {
                        id: format!("fragment_{:04}", i),
                        filters: vec![FilterPredicate::Hash {
                            columns: columns.clone(),
                            bucket: i,
                            total_buckets: *partitions,
                        }],
                        partition_keys: Default::default(),
                        estimated_rows: None,
                        estimated_bytes: None,
                    });
                }
                
                Some(PartitionDecision {
                    strategy_name: "custom_rule".to_string(),
                    fragments,
                    merge_strategy: MergeStrategy::Union,
                    estimated_speedup: *partitions as f64 * 0.7,
                })
            }
            PartitionAction::SplitByModulo { column, divisor } => {
                let mut fragments = Vec::new();
                for i in 0..*divisor {
                    fragments.push(FragmentSpec {
                        id: format!("fragment_{:04}", i),
                        filters: vec![FilterPredicate::Custom {
                            sql: format!("MOD({}, {}) = {}", column, divisor, i),
                        }],
                        partition_keys: Default::default(),
                        estimated_rows: None,
                        estimated_bytes: None,
                    });
                }
                
                Some(PartitionDecision {
                    strategy_name: "custom_rule".to_string(),
                    fragments,
                    merge_strategy: MergeStrategy::Union,
                    estimated_speedup: *divisor as f64 * 0.7,
                })
            }
            PartitionAction::SplitByRange { column, buckets } => {
                // Simplified range splitting - would need min/max values in practice
                let mut fragments = Vec::new();
                for i in 0..*buckets {
                    fragments.push(FragmentSpec {
                        id: format!("fragment_{:04}", i),
                        filters: vec![FilterPredicate::Custom {
                            sql: format!(
                                "({} >= {} AND {} < {})",
                                column,
                                i * 1000000,  // Simplified ranges
                                column,
                                (i + 1) * 1000000
                            ),
                        }],
                        partition_keys: Default::default(),
                        estimated_rows: None,
                        estimated_bytes: None,
                    });
                }
                
                Some(PartitionDecision {
                    strategy_name: "custom_rule".to_string(),
                    fragments,
                    merge_strategy: MergeStrategy::Union,
                    estimated_speedup: *buckets as f64 * 0.7,
                })
            }
            _ => None, // Other actions would be implemented similarly
        }
    }
}

#[async_trait]
impl PartitionStrategy for CustomRuleStrategy {
    fn name(&self) -> &str {
        "custom_rules"
    }
    
    async fn can_partition(&self, plan: &LogicalPlan) -> Result<bool> {
        // Check if any rule matches
        Ok(self.rules.iter().any(|rule| {
            self.evaluate_condition(&rule.condition, plan)
        }))
    }
    
    async fn partition(
        &self,
        plan: &LogicalPlan,
        _physical_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<PartitionDecision>> {
        // Find first matching rule (already sorted by priority)
        for rule in &self.rules {
            if self.evaluate_condition(&rule.condition, plan) {
                info!("Applying partition rule: {}", rule.name);
                
                if let Some(mut decision) = self.apply_action(&rule.action, plan) {
                    decision.strategy_name = format!("rule:{}", rule.name);
                    return Ok(Some(decision));
                }
            }
        }
        
        Ok(None)
    }
    
    fn priority(&self) -> i32 {
        100 // Highest priority - rules override other strategies
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
}