# DFX - HTTP SQL Query Engine for DataFusion

DFX is a high-performance HTTP API server built on Apache DataFusion, providing SQL query capabilities over various data formats (Parquet, CSV, JSON) with support for distributed query execution.

## Core Features

### 🔧 SQL Query Engine
- **Built on Apache DataFusion**: Leverages Arrow's columnar format for blazing-fast analytics
- **Standard SQL Support**: Full SQL capabilities including JOINs, aggregations, window functions, CTEs
- **Multiple Data Formats**: Query Parquet, CSV, JSON, and Arrow files directly
- **Cloud Storage Support**: Query files from S3, GCS, Azure Blob Storage, or local filesystem

### 🌐 HTTP API
- **RESTful Endpoints**: Simple HTTP interface for all operations
- **Multiple Response Formats**: Get results as JSON, CSV, or Arrow
- **Stateless Design**: Perfect for containerized deployments and auto-scaling
- **Health Checks & Metrics**: Production-ready monitoring endpoints

### 📊 Table Management
- **Dynamic Table Registration**: Register files as named tables on the fly
- **Persistent Catalog**: SQLite-based catalog maintains table definitions across restarts
- **Schema Discovery**: Automatic schema inference from data files
- **Multi-format Support**: Mix and match different file formats in the same query

### 🚀 Advanced Features (Poor Man's Distribution)
- **Query Partitioning**: Automatically split queries into parallel fragments
- **No Coordinator Required**: Fragments execute independently on different nodes
- **Result Staging**: Intermediate results stored in shared storage (S3/local)
- **Horizontal Scaling**: Add more nodes to handle more concurrent queries

## Quick Start

### Prerequisites

- Rust 1.70+
- (Optional) Sample data: nyc.parquet in project root

### Installation

```bash
# Clone the repository
git clone https://github.com/yourusername/dfx.git
cd dfx

# Build the project
cargo build --release

# Run tests
cargo test
```

### Running the Server

```bash
# Start DFX server
cargo run --bin dfx -- --port 3000 --catalog-path sqlite:///tmp/dfx_catalog.db

# Or with environment variables
export DFX_PORT=3000
export DFX_CATALOG_PATH=sqlite:///tmp/dfx_catalog.db
cargo run --bin dfx
```

### Example: Distributed Query Execution

```bash
# Run the distributed query example
cargo run --example distributed_query
```

This demonstrates:

- Loading NYC taxi data
- Partitioning a GROUP BY query into 8 fragments
- Generating fragment queries with partition filters
- Creating merge queries to combine results

## HTTP API Reference

### Base Endpoints

#### GET /health
Health check endpoint for monitoring and load balancers.

```bash
curl http://localhost:3000/health
# Response: {"status": "healthy"}
```

#### GET /metrics
Prometheus-compatible metrics endpoint.

```bash
curl http://localhost:3000/metrics
```

### Query Endpoints

#### POST /query
Execute a SQL query directly against files or registered tables.

**Request Body:**
```json
{
  "sql": "SELECT * FROM table WHERE condition",
  "format": "json" | "csv" | "arrow",  // Optional, defaults to "json"
  "limit": 1000                        // Optional result limit
}
```

**Examples:**

```bash
# Query a Parquet file directly (no registration needed)
curl -X POST http://localhost:3000/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT payment_type, COUNT(*) as count FROM '\''nyc.parquet'\'' GROUP BY payment_type ORDER BY count DESC"
  }'

# Query with CSV output format
curl -X POST http://localhost:3000/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT * FROM '\''data.csv'\'' WHERE amount > 100",
    "format": "csv"
  }'

# Query multiple files with glob pattern
curl -X POST http://localhost:3000/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT COUNT(*) FROM '\''logs/*.parquet'\'' WHERE status = '\''ERROR'\''"
  }'

# Complex query with JOIN
curl -X POST http://localhost:3000/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT u.name, COUNT(o.id) as orders FROM '\''users.csv'\'' u JOIN '\''orders.parquet'\'' o ON u.id = o.user_id GROUP BY u.name"
  }'
```

### Table Management Endpoints

#### POST /table
Register a file as a named table for easier querying.

**Request Body:**
```json
{
  "name": "table_name",
  "location": "path/to/file",
  "file_type": "parquet" | "csv" | "json"
}
```

**Example:**
```bash
# Register NYC taxi data as a table
curl -X POST http://localhost:3000/table \
  -H "Content-Type: application/json" \
  -d '{
    "name": "nyc_taxi",
    "location": "nyc.parquet",
    "file_type": "parquet"
  }'

# Now query using table name instead of file path
curl -X POST http://localhost:3000/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT payment_type, AVG(total_amount) FROM nyc_taxi GROUP BY payment_type"
  }'
```

#### GET /tables
List all registered tables.

```bash
curl http://localhost:3000/tables
# Response: ["nyc_taxi", "users", "orders"]
```

#### GET /table/{name}
Get schema information for a specific table.

```bash
curl http://localhost:3000/table/nyc_taxi
# Response: {
#   "name": "nyc_taxi",
#   "location": "nyc.parquet",
#   "schema": {
#     "fields": [
#       {"name": "payment_type", "type": "Int32"},
#       {"name": "total_amount", "type": "Float64"},
#       ...
#     ]
#   }
# }
```

#### DELETE /table/{name}
Remove a table from the catalog.

```bash
curl -X DELETE http://localhost:3000/table/nyc_taxi
```

### Job Management Endpoints (for async queries)

#### POST /job
Submit a query for asynchronous execution.

```bash
curl -X POST http://localhost:3000/job \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT * FROM large_table",
    "format": "parquet"
  }'
# Response: {"job_id": "550e8400-e29b-41d4-a716-446655440000"}
```

#### GET /job/{id}
Check job status and retrieve results if complete.

```bash
curl http://localhost:3000/job/550e8400-e29b-41d4-a716-446655440000
# Response: {
#   "id": "550e8400-e29b-41d4-a716-446655440000",
#   "status": "completed",
#   "result": {...}
# }
```

## Usage Examples

### Basic SQL Queries

```sql
-- Simple aggregation
SELECT payment_type, COUNT(*) as trips, AVG(total_amount) as avg_fare
FROM 'nyc.parquet'
GROUP BY payment_type
ORDER BY trips DESC;

-- Filter with WHERE clause
SELECT * FROM 'nyc.parquet'
WHERE passenger_count > 2 
  AND total_amount > 50
LIMIT 100;

-- Time-based analysis
SELECT DATE_TRUNC('hour', pickup_datetime) as hour,
       COUNT(*) as trips,
       AVG(trip_distance) as avg_distance
FROM 'nyc.parquet'
GROUP BY hour
ORDER BY hour;
```

### Advanced SQL Features

```sql
-- Window functions
SELECT payment_type,
       total_amount,
       ROW_NUMBER() OVER (PARTITION BY payment_type ORDER BY total_amount DESC) as rank
FROM 'nyc.parquet'
WHERE total_amount > 0;

-- Common Table Expressions (CTEs)
WITH high_value_trips AS (
  SELECT * FROM 'nyc.parquet' 
  WHERE total_amount > 100
)
SELECT payment_type, COUNT(*) as luxury_trips
FROM high_value_trips
GROUP BY payment_type;

-- Subqueries
SELECT payment_type, avg_amount
FROM (
  SELECT payment_type, AVG(total_amount) as avg_amount
  FROM 'nyc.parquet'
  GROUP BY payment_type
) t
WHERE avg_amount > 20;
```

## Architecture

### Simple Mode (Single Node)
```
┌─────────────┐       ┌─────────────┐       ┌──────────────┐
│   Client    │──────▶│   DFX API   │──────▶│  DataFusion  │
└─────────────┘       └─────────────┘       └──────────────┘
                                                    │
                                                    ▼
                                          ┌──────────────────┐
                                          │ Files (S3/Local) │
                                          └──────────────────┘
```

### Distributed Mode (Poor Man's Distribution)
```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Client    │────▶│Load Balancer│────▶│  DFX Node 1 │
└─────────────┘     └─────────────┘     └─────────────┘
                            │                    │
                            ├───────────▶┌─────────────┐
                            │            │  DFX Node 2 │
                            │            └─────────────┘
                            │                    │
                            └───────────▶┌─────────────┐
                                        │  DFX Node 3 │
                                        └─────────────┘
                                               │
                                               ▼
                                    ┌──────────────────┐
                                    │  Staging (S3)    │
                                    └──────────────────┘
```

## Poor Man's Distribution (Advanced Feature)

DFX includes an innovative approach to distributed query execution without requiring a complex coordinator:

### How It Works

1. **Query Analysis**: Automatically determines if a query can be partitioned
2. **Query Splitting**: Breaks query into independent fragments with partition filters
3. **Parallel Execution**: Each fragment runs on different nodes via load balancer
4. **Result Staging**: Fragment results written to shared storage (S3/disk)
5. **Result Merging**: Final query combines all fragment results

### Example

Original query:
```sql
SELECT payment_type, SUM(total_amount) FROM nyc_taxi GROUP BY payment_type
```

Gets split into fragments:
```sql
-- Fragment 1 (runs on Node 1)
SELECT payment_type, SUM(total_amount) FROM nyc_taxi 
WHERE (CAST(payment_type AS INT) % 4) = 0 
GROUP BY payment_type

-- Fragment 2 (runs on Node 2)
SELECT payment_type, SUM(total_amount) FROM nyc_taxi 
WHERE (CAST(payment_type AS INT) % 4) = 1 
GROUP BY payment_type
-- etc...
```

Merge query combines results:
```sql
SELECT payment_type, SUM(total_amount) 
FROM 'staging/job_xyz/*/data.parquet' 
GROUP BY payment_type
```

## Configuration

### Partitioning Configuration

```rust
let config = PartitionConfig {
max_fragments: 8,                    // Maximum number of fragments
min_fragment_size_bytes: 10_000_000, // Minimum size to trigger partitioning
strategy: PartitionStrategyChoice::Auto, // Auto-select best strategy
force_rules: vec![],                 // Custom partitioning rules
custom_splits: vec![],               // Manual partition points
};
```

### Staging Configuration

```rust
let staging_config = StagingConfig {
backend_type: "s3",
s3_bucket: Some("my-staging-bucket"),
s3_prefix: Some("dfx-staging"),
local_path: None,
ttl_hours: 24,  // Auto-cleanup after 24 hours
};
```

## Testing

### Unit Tests

```bash
cargo test
```

### Integration Tests

```bash
# Test partitioning with NYC data
cargo test --test test_partitioning

# Run comprehensive end-to-end test
cargo test --test test_end_to_end_partitioning -- --nocapture
```

The end-to-end test verifies:

1. Query execution on real data
2. Query partitioning into fragments
3. Independent fragment execution
4. Results staging to disk
5. Merge query execution
6. Result verification

## Project Structure

```
dfx/
├── src/
│   ├── main.rs              # Server entry point
│   ├── engine.rs            # Query execution engine
│   ├── partitioning/        # Query partitioning logic
│   │   ├── mod.rs          # Core traits and types
│   │   ├── analyzer.rs     # Query analysis
│   │   ├── splitter.rs     # Query splitting
│   │   └── strategies/     # Partitioning strategies
│   ├── fragments/           # Fragment lifecycle management
│   │   ├── coordinator.rs  # Distributed execution
│   │   └── manager.rs      # Fragment tracking
│   ├── staging/            # Result staging
│   │   ├── local.rs        # Local filesystem backend
│   │   └── s3.rs          # S3 backend
│   ├── handlers.rs         # HTTP API handlers
│   └── catalog.rs          # Table catalog
├── examples/
│   └── distributed_query.rs # Demo of distributed execution
└── tests/
    └── test_end_to_end_partitioning.rs # Comprehensive test
```

## Performance

With 8 parallel fragments on NYC taxi data:

- **Estimated Speedup**: 6.4x
- **Horizontal Scaling**: Linear with number of nodes
- **No Coordinator Overhead**: Direct node-to-storage communication

## Limitations

- Simple modulo-based partitioning may create uneven distributions
- Some payment types might be missed if they hash to empty fragments
- No automatic fragment result caching (yet)
- Merge queries run on a single node (not distributed)

## Future Enhancements

- [ ] Consistent hashing for better data distribution
- [ ] Fragment result caching
- [ ] Distributed merge execution
- [ ] Query plan caching
- [ ] Automatic retry with exponential backoff
- [ ] Metrics and monitoring
- [ ] WebAssembly support for edge deployment

## Contributing

Contributions are welcome! Please feel free to submit pull requests.

## License

MIT License - See LICENSE file for details