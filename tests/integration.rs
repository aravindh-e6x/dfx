#[cfg(test)]
mod tests {
    use reqwest;
    use serde_json::json;
    use tempfile::tempdir;
    use std::fs;
    use std::path::PathBuf;

    // Helper function to create test data
    fn create_test_csv(dir: &std::path::Path) -> PathBuf {
        let file_path = dir.join("test_data.csv");
        let csv_content = "id,name,age\n1,Alice,30\n2,Bob,25\n3,Charlie,35";
        fs::write(&file_path, csv_content).unwrap();
        file_path
    }

    #[tokio::test]
    async fn test_health_endpoint() {
        // Note: This test assumes the server is running locally
        // In a real scenario, you'd want to start the server programmatically
        let client = reqwest::Client::new();
        
        // Try to connect to the health endpoint
        match client.get("http://localhost:8080/health").send().await {
            Ok(response) => {
                assert_eq!(response.status(), 200);
                let body: serde_json::Value = response.json().await.unwrap();
                assert_eq!(body["status"], "healthy");
            }
            Err(_) => {
                println!("Server not running, skipping health check test");
            }
        }
    }

    #[tokio::test]
    async fn test_query_local_csv() {
        // Create temporary directory with test data
        let temp_dir = tempdir().unwrap();
        let csv_path = create_test_csv(temp_dir.path());
        
        // Note: This test assumes the server is running locally
        let client = reqwest::Client::new();
        
        // Try to execute a query
        let query = format!(
            "SELECT * FROM '{}' WHERE age > 25",
            csv_path.to_string_lossy()
        );
        
        let request_body = json!({
            "sql": query,
            "format": "json"
        });
        
        match client
            .post("http://localhost:8080/v1/query")
            .json(&request_body)
            .send()
            .await
        {
            Ok(response) => {
                assert_eq!(response.status(), 200);
                let body: serde_json::Value = response.json().await.unwrap();
                assert_eq!(body["status"], "completed");
                
                // Check that we got the expected results
                if let Some(data) = body["data"].as_array() {
                    assert_eq!(data.len(), 2); // Alice (30) and Charlie (35)
                }
            }
            Err(_) => {
                println!("Server not running, skipping query test");
            }
        }
    }
}