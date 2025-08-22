# DFX - DataFusion HTTP Service

A stateless HTTP service that provides SQL query capabilities over distributed data files stored in object storage or local filesystem.

## Features

- Execute SQL queries via REST API
- Support for Parquet, CSV, and JSON files
- Query data from S3 or local filesystem
- Stateless architecture for horizontal scaling
- JSON, CSV, and Arrow output formats

## Quick Start

### Building

```bash
cargo build --release
```

### Running

```bash
# With default configuration
cargo run

# With custom configuration
cargo run -- --config path/to/config.yaml

# With debug logging
cargo run -- --log-level debug
```

### Configuration

Edit `config/default.yaml`:

```yaml
server:
  host: "0.0.0.0"
  port: 8080

datafusion:
  target_partitions: 8
  batch_size: 8192
  memory_limit_gb: 4.0

storage:
  default: local
  local:
    root_path: "/tmp/dfx"
  # For S3 support:
  # s3:
  #   region: us-east-1
  #   access_key_id: YOUR_KEY
  #   secret_access_key: YOUR_SECRET
```

## API Usage

### Query Execution

```bash
# Query a local CSV file
curl -X POST http://localhost:8080/v1/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT * FROM '\''/path/to/data.csv'\'' WHERE age > 25",
    "format": "json"
  }'

# Query a Parquet file from S3
curl -X POST http://localhost:8080/v1/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT COUNT(*) FROM '\''s3://bucket/data.parquet'\''",
    "format": "json"
  }'

# Query with JOIN
curl -X POST http://localhost:8080/v1/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT u.*, o.total FROM '\''/data/users.csv'\'' u JOIN '\''/data/orders.csv'\'' o ON u.id = o.user_id",
    "format": "json"
  }'
```

### Health Check

```bash
curl http://localhost:8080/health
```

## SQL Examples

```sql
-- Query local CSV file
SELECT * FROM '/data/users.csv' WHERE age > 25;

-- Query S3 Parquet file
SELECT COUNT(*) as total, AVG(amount) as avg_amount 
FROM 's3://my-bucket/sales/2024/*.parquet';

-- Join multiple files
SELECT u.name, COUNT(o.id) as order_count
FROM '/data/users.csv' u
JOIN '/data/orders.csv' o ON u.id = o.user_id
GROUP BY u.name;

-- Window functions
SELECT 
  name,
  department,
  salary,
  RANK() OVER (PARTITION BY department ORDER BY salary DESC) as rank
FROM '/data/employees.parquet';
```

## Testing

```bash
# Run tests
cargo test

# Run with test output
cargo test -- --nocapture
```

## Docker

```dockerfile
FROM rust:1.75 as builder
WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/dfx /usr/local/bin/
EXPOSE 8080
CMD ["dfx"]
```

Build and run:

```bash
docker build -t dfx .
docker run -p 8080:8080 dfx
```

## Performance Tips

1. **Use Parquet format** for best performance
2. **Partition your data** to enable partition pruning
3. **Increase memory limit** for large queries
4. **Use column selection** to reduce data transfer
5. **Enable compression** on S3 files

## Limitations

- No distributed query execution (each query runs on a single node)
- Memory limited by single node capacity
- No persistent query results
- No authentication/authorization (add reverse proxy for production)

## Roadmap

- [ ] Async query execution
- [ ] Query result caching
- [ ] Table catalog persistence
- [ ] Authentication support
- [ ] Metrics and monitoring
- [ ] Query optimization hints