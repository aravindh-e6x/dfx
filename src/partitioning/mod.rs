use crate::error::Result;
use async_trait::async_trait;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

pub mod analyzer;
pub mod splitter;
pub mod strategies;

/// Represents a partition decision for a query
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionDecision {
    pub strategy_name: String,
    pub fragments: Vec<FragmentSpec>,
    pub merge_strategy: MergeStrategy,
    pub estimated_speedup: f64,
}

/// Specification for a query fragment
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FragmentSpec {
    pub id: String,
    pub filters: Vec<FilterPredicate>,
    pub partition_keys: HashMap<String, String>,
    pub estimated_rows: Option<usize>,
    pub estimated_bytes: Option<usize>,
}

/// Filter predicate to apply to a fragment
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum FilterPredicate {
    Range {
        column: String,
        min: Option<String>,
        max: Option<String>,
    },
    Hash {
        columns: Vec<String>,
        bucket: usize,
        total_buckets: usize,
    },
    In {
        column: String,
        values: Vec<String>,
    },
    Custom {
        sql: String,
    },
}

/// Strategy for merging fragment results
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum MergeStrategy {
    /// Simple union of all fragments
    Union,
    /// Aggregate partial results
    Aggregate {
        group_by: Vec<String>,
        aggregates: Vec<AggregateFunction>,
    },
    /// Sort and merge
    SortMerge {
        sort_keys: Vec<String>,
    },
    /// Custom merge query
    Custom {
        merge_sql_template: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregateFunction {
    pub function: String,
    pub column: String,
    pub alias: String,
}

/// Core trait for partition strategies
#[async_trait]
pub trait PartitionStrategy: Send + Sync {
    /// Strategy name
    fn name(&self) -> &str;
    
    /// Check if this strategy can partition the given query
    async fn can_partition(&self, plan: &LogicalPlan) -> Result<bool>;
    
    /// Generate partition decision for the query
    async fn partition(
        &self,
        plan: &LogicalPlan,
        physical_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<PartitionDecision>>;
    
    /// Priority of this strategy (higher = higher priority)
    fn priority(&self) -> i32 {
        0
    }
    
    /// As any for downcasting
    fn as_any(&self) -> &dyn Any;
}

/// Configuration for partitioning
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionConfig {
    #[serde(default = "default_max_fragments")]
    pub max_fragments: usize,
    #[serde(default = "default_min_fragment_size")]
    pub min_fragment_size_bytes: usize,
    #[serde(default = "default_strategy")]
    pub strategy: PartitionStrategyChoice,
    #[serde(default)]
    pub force_rules: Vec<String>,
    #[serde(default)]
    pub custom_splits: Vec<FragmentSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PartitionStrategyChoice {
    Auto,
    Manual,
    Rules,
    Disabled,
}

fn default_max_fragments() -> usize {
    10
}

fn default_min_fragment_size() -> usize {
    100 * 1024 * 1024 // 100MB
}

fn default_strategy() -> PartitionStrategyChoice {
    PartitionStrategyChoice::Auto
}

impl Default for PartitionConfig {
    fn default() -> Self {
        Self {
            max_fragments: default_max_fragments(),
            min_fragment_size_bytes: default_min_fragment_size(),
            strategy: default_strategy(),
            force_rules: vec![],
            custom_splits: vec![],
        }
    }
}

/// Registry for partition strategies
pub struct StrategyRegistry {
    strategies: HashMap<String, Arc<dyn PartitionStrategy>>,
}

impl StrategyRegistry {
    pub fn new() -> Self {
        Self {
            strategies: HashMap::new(),
        }
    }
    
    pub fn register(&mut self, strategy: Arc<dyn PartitionStrategy>) {
        self.strategies.insert(strategy.name().to_string(), strategy);
    }
    
    pub fn get(&self, name: &str) -> Option<Arc<dyn PartitionStrategy>> {
        self.strategies.get(name).cloned()
    }
    
    pub fn list(&self) -> Vec<String> {
        self.strategies.keys().cloned().collect()
    }
    
    /// Get strategies sorted by priority (highest first)
    pub fn get_sorted_strategies(&self) -> Vec<Arc<dyn PartitionStrategy>> {
        let mut strategies: Vec<_> = self.strategies.values().cloned().collect();
        strategies.sort_by_key(|s| -s.priority());
        strategies
    }
}

impl Default for StrategyRegistry {
    fn default() -> Self {
        let mut registry = Self::new();
        
        // Register default strategies
        registry.register(Arc::new(strategies::SizeBasedStrategy::new()));
        registry.register(Arc::new(strategies::HashBasedStrategy::new()));
        registry.register(Arc::new(strategies::TimeRangeStrategy::new()));
        
        registry
    }
}