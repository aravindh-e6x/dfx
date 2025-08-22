use super::{PartitionDecision, FragmentSpec, FilterPredicate, MergeStrategy, AggregateFunction};
use crate::error::Result;
use regex::Regex;
use std::collections::HashMap;
use tracing::{debug, info};

/// Query splitter that generates fragment queries from a partition decision
pub struct QuerySplitter;

impl QuerySplitter {
    pub fn new() -> Self {
        Self
    }
    
    /// Split a query into fragments based on partition decision
    pub fn split_query(
        &self,
        original_sql: &str,
        decision: &PartitionDecision,
    ) -> Result<Vec<FragmentQuery>> {
        let mut fragment_queries = Vec::new();
        
        for fragment in &decision.fragments {
            let fragment_sql = self.generate_fragment_sql(original_sql, fragment)?;
            
            fragment_queries.push(FragmentQuery {
                fragment_id: fragment.id.clone(),
                sql: fragment_sql,
                partition_keys: fragment.partition_keys.clone(),
            });
        }
        
        info!(
            "Split query into {} fragments using strategy '{}'",
            fragment_queries.len(),
            decision.strategy_name
        );
        
        Ok(fragment_queries)
    }
    
    /// Generate SQL for a single fragment
    fn generate_fragment_sql(&self, original_sql: &str, fragment: &FragmentSpec) -> Result<String> {
        let mut sql = original_sql.to_string();
        
        // Apply filters to the query
        for filter in &fragment.filters {
            sql = self.apply_filter(&sql, filter)?;
        }
        
        // For aggregation queries, modify to produce partial results
        sql = self.modify_for_partial_aggregation(&sql);
        
        debug!("Generated fragment SQL: {}", sql);
        Ok(sql)
    }
    
    /// Apply a filter predicate to SQL
    fn apply_filter(&self, sql: &str, filter: &FilterPredicate) -> Result<String> {
        match filter {
            FilterPredicate::Range { column, min, max } => {
                let condition = match (min, max) {
                    (Some(min), Some(max)) => format!("({} >= '{}' AND {} < '{}')", column, min, column, max),
                    (Some(min), None) => format!("{} >= '{}'", column, min),
                    (None, Some(max)) => format!("{} < '{}'", column, max),
                    (None, None) => return Ok(sql.to_string()),
                };
                
                self.add_where_clause(sql, &condition)
            }
            FilterPredicate::Hash { columns, bucket, total_buckets } => {
                // Use a simple modulo on the first column's value for partitioning
                // DataFusion doesn't have a built-in hash function, so we'll use
                // a simple numeric partitioning based on the column value
                if columns.is_empty() {
                    return Ok(sql.to_string());
                }
                
                // For simplicity, use the first column and cast to integer if needed
                let col = &columns[0];
                
                // Use CAST to ensure we have a numeric value we can partition on
                // This works for payment_type which is already numeric
                let condition = format!("(CAST({} AS INT) % {}) = {}", col, total_buckets, bucket);
                self.add_where_clause(sql, &condition)
            }
            FilterPredicate::In { column, values } => {
                let values_str = values
                    .iter()
                    .map(|v| format!("'{}'", v))
                    .collect::<Vec<_>>()
                    .join(", ");
                
                let condition = format!("{} IN ({})", column, values_str);
                self.add_where_clause(sql, &condition)
            }
            FilterPredicate::Custom { sql: custom_sql } => {
                self.add_where_clause(sql, custom_sql)
            }
        }
    }
    
    /// Add WHERE clause to SQL or extend existing WHERE
    pub fn add_where_clause(&self, sql: &str, condition: &str) -> Result<String> {
        let sql_upper = sql.to_uppercase();
        
        // Find WHERE clause position
        if let Some(where_pos) = sql_upper.find(" WHERE ") {
            // Find the end of WHERE clause (before GROUP BY, ORDER BY, etc.)
            let end_markers = [" GROUP BY ", " ORDER BY ", " LIMIT ", " HAVING "];
            let mut where_end = sql.len();
            
            for marker in &end_markers {
                if let Some(pos) = sql_upper[where_pos..].find(marker) {
                    where_end = where_end.min(where_pos + pos);
                }
            }
            
            // Insert additional condition
            let before = &sql[..where_end];
            let after = &sql[where_end..];
            Ok(format!("{} AND {}{}", before, condition, after))
        } else {
            // No WHERE clause, need to add one
            // Find position before GROUP BY, ORDER BY, etc.
            let insert_markers = [" GROUP BY ", " ORDER BY ", " LIMIT ", " HAVING "];
            let mut insert_pos = sql.len();
            
            for marker in &insert_markers {
                if let Some(pos) = sql_upper.find(marker) {
                    insert_pos = insert_pos.min(pos);
                }
            }
            
            let before = &sql[..insert_pos];
            let after = &sql[insert_pos..];
            Ok(format!("{} WHERE {}{}", before, condition, after))
        }
    }
    
    /// Modify aggregation queries to produce partial results
    fn modify_for_partial_aggregation(&self, sql: &str) -> String {
        // For now, just return the SQL as-is since fragment queries
        // should already have the correct aggregations
        // In a production system, we'd parse and modify the SQL properly
        sql.to_string()
    }
    
    /// Generate merge query for combining fragment results
    pub fn generate_merge_query(
        &self,
        staging_pattern: &str,
        merge_strategy: &MergeStrategy,
    ) -> Result<String> {
        let sql = match merge_strategy {
            MergeStrategy::Union => {
                format!("SELECT * FROM '{}'", staging_pattern)
            }
            MergeStrategy::Aggregate { group_by, aggregates } => {
                let group_clause = if group_by.is_empty() {
                    String::new()
                } else {
                    format!(" GROUP BY {}", group_by.join(", "))
                };
                
                let agg_exprs = if aggregates.is_empty() {
                    // Default: sum all numeric columns
                    "SUM(partial_count) as total_count".to_string()
                } else {
                    aggregates
                        .iter()
                        .map(|agg| {
                            match agg.function.as_str() {
                                "SUM" => format!("SUM({}) AS {}", agg.column, agg.alias),
                                "COUNT" => format!("SUM({}) AS {}", agg.column, agg.alias),
                                "MIN" => format!("MIN({}) AS {}", agg.column, agg.alias),
                                "MAX" => format!("MAX({}) AS {}", agg.column, agg.alias),
                                _ => format!("SUM({}) AS {}", agg.column, agg.alias),
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                
                let select_clause = if group_by.is_empty() {
                    agg_exprs
                } else {
                    format!("{}, {}", group_by.join(", "), agg_exprs)
                };
                
                format!(
                    "SELECT {} FROM '{}' {}",
                    select_clause,
                    staging_pattern,
                    group_clause
                )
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
        
        info!("Generated merge query: {}", sql);
        Ok(sql)
    }
}

/// Represents a fragment query to be executed
#[derive(Debug, Clone)]
pub struct FragmentQuery {
    pub fragment_id: String,
    pub sql: String,
    pub partition_keys: HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_add_where_clause() {
        let splitter = QuerySplitter::new();
        
        // Test adding WHERE to query without WHERE
        let sql = "SELECT * FROM table";
        let result = splitter.add_where_clause(sql, "id > 100").unwrap();
        assert_eq!(result, "SELECT * FROM table WHERE id > 100");
        
        // Test adding to existing WHERE
        let sql = "SELECT * FROM table WHERE status = 'active'";
        let result = splitter.add_where_clause(sql, "id > 100").unwrap();
        assert_eq!(result, "SELECT * FROM table WHERE status = 'active' AND id > 100");
        
        // Test with GROUP BY
        let sql = "SELECT region, COUNT(*) FROM table GROUP BY region";
        let result = splitter.add_where_clause(sql, "id > 100").unwrap();
        assert_eq!(result, "SELECT region, COUNT(*) FROM table WHERE id > 100 GROUP BY region");
    }
}