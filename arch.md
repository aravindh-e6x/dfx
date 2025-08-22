# DFX Architecture: HTTP Layer on DataFusion

## Executive Summary

DFX is a stateless HTTP service that provides SQL query capabilities over distributed data files (Parquet, CSV, JSON)
stored in object storage (S3, GCS, Azure). Each instance runs a complete DataFusion query engine and can handle full
queries independently, enabling horizontal scaling through load balancers without inter-node coordination.

## System Requirements

### Functional Requirements

1. **SQL Query Execution**: Support standard SQL queries via REST API
2. **Multiple Data Formats**: Query Parquet, CSV, JSON, Avro files
3. **Object Storage Integration**: Native support for S3, GCS, Azure Blob
4. **Table Management**: Dynamic table registration and schema discovery
5. **Async Execution**: Support for long-running queries with polling
6. **Result Formats**: Return results as JSON, CSV, or Arrow IPC

### Non-Functional Requirements

1. **Stateless**: No shared state between instances
2. **Horizontally Scalable**: Add instances to handle more load
3. **Cloud-Native**: Container-ready, K8s-friendly
4. **Performance**: Sub-second latency for small queries, handle GB-scale data
5. **Reliability**: Graceful error handling, query timeouts
6. **Observability**: Metrics, tracing, structured logging

### Constraints

1. **Single Query per Node**: No query fragmentation across nodes
2. **Shared Storage Required**: All nodes must access same object store
3. **Memory Bound**: Query memory limited by single node capacity
4. **No Query State Persistence**: Results not persisted between restarts

## Architecture Overview

```
┌──────────────────────────────────────────────────────┐
│                    Client Applications                │
│            (BI Tools, Notebooks, Services)            │
└────────────────────┬─────────────────────────────────┘
                     │ HTTPS
┌────────────────────▼─────────────────────────────────┐
│                   Load Balancer                       │
│          (K8s Service / ALB / nginx / HAProxy)        │
└──────┬──────────────┬──────────────┬─────────────────┘
       │              │              │
┌──────▼───┐   ┌─────▼────┐   ┌────▼─────┐
│  DFX-1   │   │  DFX-2   │   │  DFX-N   │  ← Stateless Instances
│          │   │          │   │          │
│ ┌──────┐ │   │ ┌──────┐ │   │ ┌──────┐ │
│ │Axum  │ │   │ │Axum  │ │   │ │Axum  │ │  ← HTTP Layer
│ └──┬───┘ │   │ └──┬───┘ │   │ └──┬───┘ │
│ ┌──▼───┐ │   │ ┌──▼───┐ │   │ ┌──▼───┐ │
│ │Engine│ │   │ │Engine│ │   │ │Engine│ │  ← DataFusion
│ └──┬───┘ │   │ └──┬───┘ │   │ └──┬───┘ │
└────┼─────┘   └────┼─────┘   └────┼─────┘
     │              │              │
     └──────────────┼──────────────┘
                    │
           ┌────────▼────────┐
           │  Object Storage │
           │   (S3/GCS/Azure)│
           └─────────────────┘
```

## Component Design

### 1. HTTP Server Layer (Axum)

**Responsibilities:**

- Request routing and validation
- Authentication/authorization (optional)
- Request/response serialization
- Error handling and status codes
- CORS, compression, rate limiting

**Key Endpoints:**

```yaml
# Query Operations
POST /v1/query:
  description: Execute SQL query
  request:
    sql: string
    format: json|csv|arrow|parquet
    async: boolean
    timeout_seconds: number
    max_rows: number
  response:
    query_id: uuid
    status: queued|running|completed|failed
    data: array (if sync)
    next_url: string (if async)
    metadata:
      row_count: number
      execution_time_ms: number
      bytes_scanned: number

GET /v1/query/{query_id}:
  description: Get async query status/results
  response:
    query_id: uuid
    status: queued|running|completed|failed
    progress: number (0-100)
    data: array (if completed)
    error: string (if failed)

DELETE /v1/query/{query_id}:
  description: Cancel running query

# Table Management  
POST /v1/table:
  description: Register external table
  request:
    name: string
    location: string (s3://...)
    format: parquet|csv|json|avro
    schema: object (optional)
    partition_cols: array (optional)

GET /v1/table:
  description: List registered tables

GET /v1/table/{name}:
  description: Get table metadata and schema

DELETE /v1/table/{name}:
  description: Unregister table

# Admin Operations
GET /health:
  description: Health check for load balancer

GET /ready:
  description: Readiness check

GET /metrics:
  description: Prometheus metrics
```

### 2. Query Engine (DataFusion Wrapper)

**Responsibilities:**

- SessionContext management
- Query planning and optimization
- Physical execution
- Memory management
- Result materialization

**Design Decisions:**

```rust
pub struct QueryEngine {
    // Shared across all queries
    runtime: Arc<Runtime>,
    object_store_registry: Arc<ObjectStoreRegistry>,

    // Configuration
    memory_limit: usize,
    target_partitions: usize,
    batch_size: usize,
}

impl QueryEngine {
    pub async fn execute_query(&self, request: QueryRequest) -> Result<QueryResult> {
        // 1. Create isolated context per query
        let ctx = self.create_context()?;

        // 2. Register tables for this query
        self.register_tables(&ctx).await?;

        // 3. Parse and optimize query
        let logical_plan = ctx.sql(&request.sql).await?;

        // 4. Execute with timeout
        let result = tokio::time::timeout(
            Duration::from_secs(request.timeout_seconds),
            self.execute_plan(logical_plan)
        ).await??;

        // 5. Format results
        self.format_results(result, request.format)
    }
}
```

### 3. Storage Layer

**Object Store Configuration:**

```rust
pub struct StorageConfig {
    pub primary: StoreType,
    pub stores: HashMap<String, StoreConfig>,
}

pub enum StoreType {
    S3 {
        bucket: String,
        region: String,
        access_key: Option<String>,
        secret_key: Option<String>,
        endpoint: Option<String>, // For S3-compatible stores
    },
    GCS {
        bucket: String,
        service_account_path: Option<String>,
    },
    Azure {
        account: String,
        container: String,
        access_key: Option<String>,
    },
    Local {
        path: PathBuf,
    },
}
```

**Table Registry:**

```rust
pub struct TableRegistry {
    tables: Arc<RwLock<HashMap<String, TableMetadata>>>,
}

pub struct TableMetadata {
    pub name: String,
    pub location: String,
    pub format: FileFormat,
    pub schema: SchemaRef,
    pub partition_columns: Vec<String>,
    pub statistics: Option<Statistics>,
}
```

## Data Flow

### Synchronous Query Execution

```mermaid
sequenceDiagram
    Client->>LoadBalancer: POST /v1/query
    LoadBalancer->>DFX: Forward request
    DFX->>DFX: Validate request
    DFX->>DFX: Create SessionContext
    DFX->>Storage: List files
    Storage-->>DFX: File metadata
    DFX->>DFX: Build logical plan
    DFX->>DFX: Optimize plan
    DFX->>Storage: Read data
    Storage-->>DFX: Data batches
    DFX->>DFX: Execute operators
    DFX->>DFX: Collect results
    DFX-->>Client: JSON response
```

### Asynchronous Query Execution

```mermaid
sequenceDiagram
    Client->>DFX: POST /v1/query?async=true
    DFX-->>Client: 202 Accepted + query_id
    DFX->>DFX: Spawn background task
    
    loop Poll for results
        Client->>DFX: GET /v1/query/{id}
        alt Query running
            DFX-->>Client: Status: running
        else Query complete
            DFX-->>Client: Status: complete + data
        end
    end
```

## Error Handling

### Error Categories

1. **Client Errors (4xx)**
    - Invalid SQL syntax
    - Table not found
    - Unauthorized access
    - Request validation failures

2. **Server Errors (5xx)**
    - Out of memory
    - Storage access failures
    - Internal panics
    - Timeout errors

### Error Response Format

```json
{
  "error": {
    "code": "INVALID_SQL",
    "message": "Syntax error at line 1, column 15",
    "details": {
      "line": 1,
      "column": 15,
      "hint": "Did you mean 'SELECT'?"
    },
    "request_id": "uuid-here"
  }
}
```

### Resilience Patterns

1. **Query Timeout**: Kill queries exceeding time limit
2. **Memory Limits**: Abort queries exceeding memory threshold
3. **Circuit Breaker**: Temporarily reject queries if system overloaded
4. **Retry Logic**: Automatic retry for transient storage errors
5. **Graceful Degradation**: Return partial results with warning

## Performance Optimization

### Query Optimization

1. **Predicate Pushdown**: Push filters to storage layer
2. **Projection Pushdown**: Only read required columns
3. **Partition Pruning**: Skip irrelevant partitions
4. **Join Reordering**: Optimize join order based on statistics
5. **Aggregate Pushdown**: Compute aggregates during scan

### System Optimization

1. **Connection Pooling**: Reuse storage connections
2. **Query Caching**: Cache frequently accessed data
3. **Result Caching**: Cache query results (with TTL)
4. **Columnar Processing**: Leverage Arrow columnar format
5. **Vectorized Execution**: Process data in batches

### Resource Management

```yaml
memory:
  query_memory_limit: 2GB
  system_memory_reserve: 512MB
  spill_to_disk_threshold: 80%

concurrency:
  max_concurrent_queries: 10
  max_threads_per_query: 4
  queue_size: 100

timeouts:
  default_query_timeout: 300s
  max_query_timeout: 3600s
  idle_connection_timeout: 60s
```

## Deployment Strategy

### Container Image

```dockerfile
# Multi-stage build
FROM rust:1.75 as builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
RUN cargo fetch
COPY src ./src
RUN cargo build --release

# Runtime image
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*
    
COPY --from=builder /app/target/release/dfx /usr/local/bin/
EXPOSE 8080
USER nobody
ENTRYPOINT ["dfx"]
```

### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dfx
spec:
  replicas: 3
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  template:
    spec:
      containers:
        - name: dfx
          image: dfx:latest
          ports:
            - containerPort: 8080
          env:
            - name: RUST_LOG
              value: info,dfx=debug
            - name: AWS_REGION
              value: us-east-1
          resources:
            requests:
              memory: "2Gi"
              cpu: "1"
            limits:
              memory: "4Gi"
              cpu: "2"
          livenessProbe:
            httpGet:
              path: /health
              port: 8080
            periodSeconds: 10
          readinessProbe:
            httpGet:
              path: /ready
              port: 8080
            periodSeconds: 5
```

### Horizontal Pod Autoscaler

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: dfx-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: dfx
  minReplicas: 2
  maxReplicas: 10
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80
```

## Monitoring & Observability

### Metrics (Prometheus)

```rust
// Key metrics to track
- dfx_query_total{status="success|failure"}
- dfx_query_duration_seconds{quantile="0.5|0.9|0.99"}
- dfx_query_bytes_scanned_total
- dfx_query_rows_returned_total
- dfx_active_queries_gauge
- dfx_query_queue_size_gauge
- dfx_table_registry_size_gauge
- dfx_memory_usage_bytes
- dfx_storage_requests_total{operation="read|list"}
- dfx_storage_request_duration_seconds
```

### Logging

```json
{
  "timestamp": "2024-01-20T10:30:45Z",
  "level": "INFO",
  "message": "Query executed successfully",
  "query_id": "550e8400-e29b-41d4-a716-446655440000",
  "sql": "SELECT * FROM users LIMIT 10",
  "duration_ms": 145,
  "rows_returned": 10,
  "bytes_scanned": 1048576,
  "client_ip": "192.168.1.100"
}
```

### Distributed Tracing

```rust
// OpenTelemetry integration
- Trace query execution flow
- Track storage operations
- Measure operator performance
- Identify bottlenecks
```

## Security Considerations

### Authentication & Authorization

```rust
pub enum AuthMethod {
    None,
    ApiKey {
        header_name: String,
    },
    JWT {
        issuer: String,
        audience: String,
        public_key: String,
    },
    OAuth2 {
        provider: String,
        client_id: String,
        client_secret: String,
    },
}

pub struct Authorization {
    pub enabled: bool,
    pub rules: Vec<AuthRule>,
}

pub struct AuthRule {
    pub pattern: String,  // Table pattern (e.g., "finance.*")
    pub actions: Vec<Action>,  // [SELECT, INSERT, UPDATE, DELETE]
    pub principals: Vec<String>,  // User/role identifiers
}
```

### Data Security

1. **Encryption in Transit**: TLS for all HTTP connections
2. **Encryption at Rest**: Leverage storage provider encryption
3. **Query Sanitization**: Prevent SQL injection
4. **Resource Limits**: Prevent DoS through resource exhaustion
5. **Audit Logging**: Track all query operations

## Testing Strategy

### Unit Tests

```rust
#[cfg(test)]
mod tests {
    // Test query parsing
    // Test plan optimization
    // Test result formatting
    // Test error handling
}
```

### Integration Tests

```rust
// Test end-to-end query execution
// Test storage integration
// Test concurrent queries
// Test error scenarios
```

### Load Testing

```yaml
# K6 load test script
scenarios:
  steady_load:
    executor: constant-arrival-rate
    rate: 100
    timeUnit: 1s
    duration: 10m

  spike_test:
    executor: ramping-arrival-rate
    startRate: 10
    stages:
      - duration:
          2m, target: 100
      - duration:
          1m, target: 500
      - duration:
          2m, target: 100
```

### Benchmark Suite

```rust
// Benchmark different query patterns
- Simple SELECT
- Aggregations
- Joins
- Window functions
- Large result sets
```

## Migration Path

### Phase 1: MVP (Week 1-2)

- Basic HTTP server
- Simple SELECT queries
- S3 integration
- JSON output format

### Phase 2: Core Features (Week 3-4)

- Table registration API
- Multiple file formats
- Query optimization
- Error handling

### Phase 3: Production Features (Week 5-6)

- Async queries
- Authentication
- Metrics & monitoring
- Docker & K8s deployment

### Phase 4: Advanced Features (Week 7-8)

- Query caching
- Result pagination
- Partition pruning
- Performance tuning

## Open Questions & Decisions

1. **Query Result Storage**: Should we persist results for async queries?
    - Option A: Store in object storage (S3)
    - Option B: Use Redis/Cache
    - Option C: Keep in memory only

2. **Table Catalog Persistence**: How to share table definitions?
    - Option A: Config file in container
    - Option B: External database (PostgreSQL)
    - Option C: Object storage metadata

3. **Query Queue Management**: How to handle overload?
    - Option A: Simple in-memory queue
    - Option B: External queue (SQS/RabbitMQ)
    - Option C: Reject immediately

4. **Multi-Tenancy**: How to isolate tenants?
    - Option A: Separate deployments
    - Option B: Namespace isolation
    - Option C: Row-level security

5. **Caching Strategy**: What to cache?
    - Option A: Query results only
    - Option B: Parsed plans
    - Option C: File metadata
    - Option D: All of the above

## Appendix

### A. Configuration Schema

```yaml
server:
  host: 0.0.0.0
  port: 8080
  workers: 4
  max_connections: 1000
  request_timeout: 30s

datafusion:
  target_partitions: 8
  batch_size: 8192
  memory_fraction: 0.8
  enable_statistics: true

storage:
  default: s3
  stores:
    s3:
      bucket: my-data-lake
      region: us-east-1
      max_connections: 100
      retry_attempts: 3

tables:
  auto_discover: true
  discovery_path: s3://bucket/catalog/
  refresh_interval: 60s

security:
  auth_enabled: false
  tls_enabled: false

monitoring:
  metrics_enabled: true
  metrics_port: 9090
  tracing_enabled: true
  tracing_endpoint: http://jaeger:14268
```

### B. API Client Examples

**Python Client:**

```python
import requests
import pandas as pd

class DFXClient:
    def __init__(self, host="http://localhost:8080"):
        self.host = host
        
    def query(self, sql, format="json"):
        response = requests.post(
            f"{self.host}/v1/query",
            json={"sql": sql, "format": format}
        )
        response.raise_for_status()
        return pd.DataFrame(response.json()["data"])
        
    def register_table(self, name, location, format="parquet"):
        response = requests.post(
            f"{self.host}/v1/table",
            json={
                "name": name,
                "location": location,
                "format": format
            }
        )
        response.raise_for_status()
        return response.json()

# Usage
client = DFXClient()
df = client.query("SELECT * FROM users WHERE age > 25")
print(df.head())
```

**JavaScript Client:**

```javascript
class DFXClient {
    constructor(host = 'http://localhost:8080') {
        this.host = host;
    }

    async query(sql, options = {}) {
        const response = await fetch(`${this.host}/v1/query`, {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({sql, ...options})
        });

        if (!response.ok) {
            throw new Error(`Query failed: ${response.statusText}`);
        }

        return response.json();
    }

    async registerTable(name, location, format = 'parquet') {
        const response = await fetch(`${this.host}/v1/table`, {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({name, location, format})
        });

        if (!response.ok) {
            throw new Error(`Registration failed: ${response.statusText}`);
        }

        return response.json();
    }
}

// Usage
const client = new DFXClient();
const result = await client.query('SELECT COUNT(*) FROM orders');
console.log(result.data);
```

### C. Common SQL Patterns

```sql
-- Basic queries
SELECT *
FROM users
WHERE age > 25;
SELECT COUNT(*)
FROM orders
WHERE status = 'completed';

-- Aggregations
SELECT DATE_TRUNC('day', created_at) as day,
    COUNT(*) as order_count,
    SUM(amount) as total_amount
FROM orders
GROUP BY day
ORDER BY day DESC;

-- Joins
SELECT u.name,
       COUNT(o.id) as order_count
FROM users u
         LEFT JOIN orders o ON u.id = o.user_id
GROUP BY u.name;

-- Window functions
SELECT name,
       salary,
       RANK() OVER (PARTITION BY department ORDER BY salary DESC) as rank
FROM employees;

-- CTEs
WITH monthly_sales AS (SELECT DATE_TRUNC('month', date) as month, SUM (amount) as total
FROM sales
GROUP BY month
    )
SELECT *
FROM monthly_sales
WHERE total > 10000;
```

## References

- [DataFusion Documentation](https://arrow.apache.org/datafusion/)
- [Apache Arrow](https://arrow.apache.org/)
- [Axum Web Framework](https://github.com/tokio-rs/axum)
- [Object Store Crate](https://docs.rs/object_store/)
- [Kubernetes Patterns](https://kubernetes.io/docs/concepts/)