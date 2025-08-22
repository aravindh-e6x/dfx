use crate::error::Result;
use crate::partitioning::MergeStrategy;

/// Handles merging of fragment results
pub struct FragmentMerger;

impl FragmentMerger {
    pub fn new() -> Self {
        Self
    }
    
    /// Generate merge query based on strategy
    pub fn generate_merge_query(
        &self,
        staging_pattern: &str,
        strategy: &MergeStrategy,
    ) -> Result<String> {
        let query = match strategy {
            MergeStrategy::Union => {
                format!("SELECT * FROM '{}'", staging_pattern)
            }
            MergeStrategy::Aggregate { group_by, aggregates } => {
                // Build aggregation query
                let group_clause = if group_by.is_empty() {
                    String::new()
                } else {
                    format!(" GROUP BY {}", group_by.join(", "))
                };
                
                format!("SELECT * FROM '{}'{}", staging_pattern, group_clause)
            }
            MergeStrategy::SortMerge { sort_keys } => {
                format!(
                    "SELECT * FROM '{}' ORDER BY {}",
                    staging_pattern,
                    sort_keys.join(", ")
                )
            }
            MergeStrategy::Custom { merge_sql_template } => {
                merge_sql_template.replace("{staging}", staging_pattern)
            }
        };
        
        Ok(query)
    }
}