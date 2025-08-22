use dfx::partitioning::{PartitionConfig, PartitionStrategyChoice};
use dfx::partitioning::analyzer::QueryAnalyzer;
use dfx::partitioning::splitter::QuerySplitter;
use dfx::partitioning::strategies::{HashBasedStrategy, SizeBasedStrategy};
use dfx::partitioning::StrategyRegistry;
use datafusion::prelude::*;
use std::sync::Arc;

#[tokio::test]
async fn test_hash_based_partitioning() {
    // Create a SessionContext
    let ctx = SessionContext::new();
    
    // Register the NYC taxi parquet file
    let nyc_path = std::env::home_dir()
        .unwrap()
        .join("Downloads/nyc.parquet");
    
    if nyc_path.exists() {
        ctx.register_parquet("nyc_taxi", nyc_path.to_str().unwrap(), Default::default())
            .await
            .unwrap();
        println!("Registered NYC taxi data from: {}", nyc_path.display());
    } else {
        println!("NYC taxi data not found at: {}, skipping test", nyc_path.display());
        return;
    }
    
    // Test with actual NYC taxi query
    let query = "SELECT payment_type, SUM(total_amount) as total FROM nyc_taxi GROUP BY payment_type";
    
    // Create strategy registry and analyzer
    let mut registry = StrategyRegistry::new();
    registry.register(Arc::new(HashBasedStrategy::new()));
    
    let analyzer = QueryAnalyzer::new(Arc::new(registry));
    
    // Create partition config
    let config = PartitionConfig {
        max_fragments: 4,
        min_fragment_size_bytes: 0,
        strategy: PartitionStrategyChoice::Auto,
        force_rules: vec![],
        custom_splits: vec![],
    };
    
    // Analyze for partitioning
    let decision = analyzer.analyze(&ctx, query, &config).await.unwrap();
    
    if let Some(decision) = decision {
        println!("Partition strategy: {}", decision.strategy_name);
        println!("Number of fragments: {}", decision.fragments.len());
        
        // Test query splitting
        let splitter = QuerySplitter::new();
        let fragment_queries = splitter.split_query(query, &decision).unwrap();
        
        println!("Fragment queries generated:");
        for (i, frag) in fragment_queries.iter().enumerate() {
            println!("Fragment {}: {}", i, frag.sql);
        }
        
        // Generate merge query
        let merge_query = splitter.generate_merge_query(
            "staging/test_job/*/data.parquet",
            &decision.merge_strategy
        ).unwrap();
        
        println!("Merge query: {}", merge_query);
        
        assert!(decision.fragments.len() > 1);
        assert!(fragment_queries.len() == decision.fragments.len());
    } else {
        println!("No partitioning decision made");
    }
}

#[tokio::test]
async fn test_query_splitting_with_filter() {
    let splitter = QuerySplitter::new();
    
    // Test adding WHERE clause to query without WHERE
    let sql = "SELECT * FROM orders";
    let result = splitter.add_where_clause(sql, "customer_id > 100").unwrap();
    assert_eq!(result, "SELECT * FROM orders WHERE customer_id > 100");
    
    // Test adding to existing WHERE
    let sql = "SELECT * FROM orders WHERE status = 'active'";
    let result = splitter.add_where_clause(sql, "customer_id > 100").unwrap();
    assert_eq!(result, "SELECT * FROM orders WHERE status = 'active' AND customer_id > 100");
    
    // Test with GROUP BY
    let sql = "SELECT region, COUNT(*) FROM orders GROUP BY region";
    let result = splitter.add_where_clause(sql, "date > '2024-01-01'").unwrap();
    assert_eq!(result, "SELECT region, COUNT(*) FROM orders WHERE date > '2024-01-01' GROUP BY region");
}

#[tokio::test]
async fn test_staging_local() {
    use dfx::staging::{StagingBackend, StagingFormat};
    use dfx::staging::local::LocalStagingBackend;
    use dfx::models::QueryData;
    use tempfile::tempdir;
    
    // Create temp directory for staging
    let temp_dir = tempdir().unwrap();
    let staging_path = temp_dir.path().to_str().unwrap();
    
    let backend = LocalStagingBackend::new(staging_path).unwrap();
    
    // Create test data
    let test_data = QueryData::Json(vec![
        serde_json::json!({"id": 1, "name": "Alice"}),
        serde_json::json!({"id": 2, "name": "Bob"}),
    ]);
    
    // Write fragment
    let location = backend.write_fragment(
        "job_123",
        "fragment_001",
        &test_data,
        StagingFormat::Json
    ).await.unwrap();
    
    println!("Staged data at: {}", location.path);
    
    // Read fragment back
    let read_data = backend.read_fragment(&location).await.unwrap();
    
    // Verify data matches
    match (test_data, read_data) {
        (QueryData::Json(original), QueryData::Json(read)) => {
            assert_eq!(original.len(), read.len());
            println!("Successfully wrote and read {} records", original.len());
        }
        _ => panic!("Data format mismatch"),
    }
    
    // List fragments
    let fragments = backend.list_fragments("job_123").await.unwrap();
    assert_eq!(fragments.len(), 1);
    
    // Cleanup
    backend.cleanup_job("job_123").await.unwrap();
    
    // Verify cleanup
    let fragments_after = backend.list_fragments("job_123").await.unwrap();
    assert_eq!(fragments_after.len(), 0);
}

fn main() {
    println!("Run tests with: cargo test --test test_partitioning");
}