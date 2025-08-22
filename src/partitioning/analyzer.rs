use super::{PartitionConfig, PartitionDecision, PartitionStrategyChoice, StrategyRegistry};
use crate::error::{DfxError, Result};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Query analyzer that determines if and how to partition a query
pub struct QueryAnalyzer {
    strategy_registry: Arc<StrategyRegistry>,
}

impl QueryAnalyzer {
    pub fn new(strategy_registry: Arc<StrategyRegistry>) -> Self {
        Self { strategy_registry }
    }
    
    /// Analyze a query and determine partition strategy
    pub async fn analyze(
        &self,
        ctx: &SessionContext,
        sql: &str,
        config: &PartitionConfig,
    ) -> Result<Option<PartitionDecision>> {
        // Parse SQL to logical plan
        let df = ctx.sql(sql).await?;
        let logical_plan = df.into_optimized_plan()?;
        
        // Create physical plan for statistics
        let physical_plan = ctx.create_physical_plan(&logical_plan).await?;
        
        // Analyze based on configuration
        match config.strategy {
            PartitionStrategyChoice::Disabled => {
                debug!("Partitioning disabled by configuration");
                Ok(None)
            }
            PartitionStrategyChoice::Manual => {
                // Use custom splits from config
                if config.custom_splits.is_empty() {
                    warn!("Manual strategy selected but no custom splits provided");
                    Ok(None)
                } else {
                    Ok(Some(PartitionDecision {
                        strategy_name: "manual".to_string(),
                        fragments: config.custom_splits.clone(),
                        merge_strategy: super::MergeStrategy::Union,
                        estimated_speedup: config.custom_splits.len() as f64 * 0.8,
                    }))
                }
            }
            PartitionStrategyChoice::Rules => {
                // Apply forced rules or all rules
                self.apply_rules(&logical_plan, &physical_plan, &config.force_rules).await
            }
            PartitionStrategyChoice::Auto => {
                // Try strategies in priority order
                self.auto_select(&logical_plan, &physical_plan, config).await
            }
        }
    }
    
    /// Automatically select best partitioning strategy
    async fn auto_select(
        &self,
        logical_plan: &LogicalPlan,
        physical_plan: &Arc<dyn ExecutionPlan>,
        config: &PartitionConfig,
    ) -> Result<Option<PartitionDecision>> {
        let strategies = self.strategy_registry.get_sorted_strategies();
        
        for strategy in strategies {
            debug!("Trying strategy: {}", strategy.name());
            
            if strategy.can_partition(logical_plan).await? {
                if let Some(mut decision) = strategy.partition(logical_plan, physical_plan).await? {
                    // Check if decision respects config limits
                    if decision.fragments.len() > config.max_fragments {
                        info!(
                            "Strategy {} produced {} fragments, limiting to {}",
                            strategy.name(),
                            decision.fragments.len(),
                            config.max_fragments
                        );
                        decision.fragments.truncate(config.max_fragments);
                    }
                    
                    info!(
                        "Selected strategy '{}' with {} fragments",
                        strategy.name(),
                        decision.fragments.len()
                    );
                    
                    return Ok(Some(decision));
                }
            }
        }
        
        debug!("No suitable partitioning strategy found");
        Ok(None)
    }
    
    /// Apply specific rules
    async fn apply_rules(
        &self,
        logical_plan: &LogicalPlan,
        physical_plan: &Arc<dyn ExecutionPlan>,
        force_rules: &[String],
    ) -> Result<Option<PartitionDecision>> {
        // Get custom rules strategy
        if let Some(strategy) = self.strategy_registry.get("custom_rules") {
            if !force_rules.is_empty() {
                // TODO: Filter rules by name
                info!("Applying forced rules: {:?}", force_rules);
            }
            
            return strategy.partition(logical_plan, physical_plan).await;
        }
        
        warn!("Rules strategy requested but not available");
        Ok(None)
    }
    
    /// Check if a query should be partitioned based on heuristics
    pub fn should_partition(&self, logical_plan: &LogicalPlan) -> bool {
        // Simple heuristics
        use datafusion::logical_expr::LogicalPlan::*;
        
        match logical_plan {
            TableScan(_) => true,
            Aggregate(_) => true,
            Join(_) => true,
            Sort(_) => true,
            Filter(f) => self.should_partition(&f.input),
            Projection(p) => self.should_partition(&p.input),
            _ => false,
        }
    }
}

/// Statistics about a query for partition decisions
#[derive(Debug, Clone)]
pub struct QueryStatistics {
    pub estimated_rows: Option<usize>,
    pub estimated_bytes: Option<usize>,
    pub has_aggregation: bool,
    pub has_join: bool,
    pub has_sort: bool,
    pub table_count: usize,
}

impl QueryStatistics {
    pub async fn from_plan(physical_plan: &Arc<dyn ExecutionPlan>) -> Self {
        let stats = physical_plan.statistics();
        
        Self {
            estimated_rows: stats.num_rows,
            estimated_bytes: stats.total_byte_size,
            has_aggregation: false, // Would need logical plan analysis
            has_join: false,
            has_sort: false,
            table_count: 1,
        }
    }
}