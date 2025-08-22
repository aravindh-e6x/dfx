// Example demonstrating the poor man's distribution system
use dfx::partitioning::{PartitionConfig, PartitionStrategyChoice};
use dfx::partitioning::analyzer::QueryAnalyzer;
use dfx::partitioning::splitter::QuerySplitter;
use dfx::partitioning::strategies::HashBasedStrategy;
use dfx::partitioning::StrategyRegistry;
use datafusion::prelude::*;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Poor Man's Distribution Demo ===\n");
    
    // Example query using NYC taxi data
    let query = "
        SELECT 
            payment_type,
            passenger_count,
            SUM(total_amount) as total_revenue,
            AVG(trip_distance) as avg_distance,
            COUNT(*) as trip_count
        FROM nyc_taxi
        WHERE passenger_count > 0
        GROUP BY payment_type, passenger_count
        ORDER BY total_revenue DESC
    ";
    
    println!("Original Query:");
    println!("{}\n", query);
    
    // Create a SessionContext for query analysis
    let ctx = SessionContext::new();
    
    // Register the NYC taxi parquet file
    let nyc_path = std::env::home_dir()
        .unwrap()
        .join("Downloads/nyc.parquet");
    
    if nyc_path.exists() {
        ctx.register_parquet("nyc_taxi", nyc_path.to_str().unwrap(), Default::default())
            .await?;
        println!("✓ Registered NYC taxi data from: {}\n", nyc_path.display());
    } else {
        println!("⚠️  NYC taxi data not found at: {}", nyc_path.display());
        println!("   Please ensure nyc.parquet is in your Downloads folder\n");
    }
    
    // Set up strategy registry with hash-based partitioning
    let mut registry = StrategyRegistry::new();
    registry.register(Arc::new(HashBasedStrategy::new()));
    
    let analyzer = QueryAnalyzer::new(Arc::new(registry));
    
    // Configure partitioning - split into 8 fragments
    let config = PartitionConfig {
        max_fragments: 8,
        min_fragment_size_bytes: 0, // For demo, ignore size limits
        strategy: PartitionStrategyChoice::Auto,
        force_rules: vec![],
        custom_splits: vec![],
    };
    
    println!("Partition Configuration:");
    println!("  Max Fragments: {}", config.max_fragments);
    println!("  Strategy: Auto\n");
    
    // Analyze and partition the query
    match analyzer.analyze(&ctx, query, &config).await {
        Ok(Some(decision)) => {
            println!("✓ Query can be partitioned!");
            println!("  Strategy: {}", decision.strategy_name);
            println!("  Fragments: {}", decision.fragments.len());
            println!("  Estimated Speedup: {:.1}x\n", decision.estimated_speedup);
            
            // Generate fragment queries
            let splitter = QuerySplitter::new();
            let fragment_queries = splitter.split_query(query, &decision)?;
            
            println!("Generated Fragment Queries:");
            println!("{}", "-".repeat(50));
            
            for (i, fragment) in fragment_queries.iter().enumerate() {
                println!("\n📄 Fragment {} ({})", i + 1, fragment.fragment_id);
                
                // Extract just the WHERE clause for display
                if let Some(where_start) = fragment.sql.find("WHERE") {
                    if let Some(group_start) = fragment.sql.find("GROUP BY") {
                        let where_clause = &fragment.sql[where_start..group_start];
                        println!("  {}", where_clause.trim());
                    }
                }
            }
            
            println!("\n{}", "-".repeat(50));
            
            // Generate merge query
            let staging_pattern = "staging/job_xyz/fragment_*/data.parquet";
            let merge_query = splitter.generate_merge_query(
                staging_pattern,
                &decision.merge_strategy
            )?;
            
            println!("\n🔀 Merge Query:");
            println!("{}\n", merge_query);
            
            // Explain the execution flow
            println!("📊 Execution Flow:");
            println!("1. Each fragment query runs on a different node");
            println!("2. Fragment results are written to: {}", staging_pattern);
            println!("3. Merge query combines all fragment results");
            println!("4. Final result returned to client");
            
            println!("\n✨ Benefits:");
            println!("- {} fragments can run in parallel", decision.fragments.len());
            println!("- No coordinator needed - load balancer distributes work");
            println!("- Failed fragments can be retried independently");
            println!("- Scales horizontally by adding more nodes");
        }
        Ok(None) => {
            println!("ℹ️  Query doesn't need partitioning");
            println!("   Would execute as single query");
        }
        Err(e) => {
            println!("❌ Error analyzing query: {}", e);
        }
    }
    
    Ok(())
}