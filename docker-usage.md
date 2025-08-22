# Docker Deployment Guide

This guide explains how to deploy DFX using Docker and Docker Compose with load balancing.

## Quick Start

### 1. Build and Start Services

```bash
# Build the Docker image and start all services
docker-compose up --build

# Or run in detached mode
docker-compose up -d --build
```

This will start:
- **4 DFX instances** (dfx1, dfx2, dfx3, dfx4)
- **1 Nginx load balancer** (distributing requests across all instances)
- **Shared volumes** for staging area and data

### 2. Test the Setup

```bash
# Check health through load balancer
curl http://localhost/health

# Execute a query
curl -X POST http://localhost/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT 1 as test"
  }'

# Register a table
curl -X POST http://localhost/table \
  -H "Content-Type: application/json" \
  -d '{
    "name": "nyc_taxi",
    "location": "/app/data/nyc.parquet",
    "file_type": "parquet"
  }'
```

## Architecture

```
       Client
          |
          v
    Nginx (port 80)
    Load Balancer
    (least_conn)
          |
    +-----+-----+-----+
    |     |     |     |
    v     v     v     v
  DFX1  DFX2  DFX3  DFX4
    |     |     |     |
    +-----+-----+-----+
          |
          v
    Shared Staging
     Volume (NFS)
```

## Configuration

### Scaling Up/Down

To change the number of DFX instances:

1. Edit `docker-compose.yml` to add/remove services
2. Update `nginx.conf` to include new servers
3. Rebuild and restart:

```bash
docker-compose down
docker-compose up --build --scale dfx=8  # Scale to 8 instances
```

### Data Management

Place your data files in the `./data` directory. They will be available at `/app/data/` inside containers:

```bash
# Copy data to the data directory
cp nyc.parquet ./data/

# Query it
curl -X POST http://localhost/query \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT COUNT(*) FROM '\''/app/data/nyc.parquet'\''"
  }'
```

### Environment Variables

Create a `.env` file based on `.env.example`:

```bash
cp .env.example .env
# Edit .env with your configuration
```

Key variables:
- `RUST_LOG`: Logging level (debug, info, warn, error)
- `DFX_INSTANCES`: Number of instances (update docker-compose.yml accordingly)
- `DATA_DIR`: Local directory containing data files

## Load Balancing Strategy

Nginx is configured with:
- **Least connections** algorithm for even distribution
- **Health checks** with automatic failover
- **Keep-alive connections** for better performance
- **Large timeouts** (600s) for long-running queries

## Monitoring

### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f dfx1
docker-compose logs -f nginx

# Check nginx access logs
docker exec dfx-loadbalancer cat /var/log/nginx/dfx_access.log
```

### Check Service Status

```bash
# View running containers
docker-compose ps

# Check resource usage
docker stats
```

### Health Checks

Each DFX instance has a health check that runs every 30 seconds:

```bash
# Check individual instance health
curl http://localhost:3001/health  # If exposing individual ports
```

## Using with S3 Staging

To use S3 for staging instead of local volumes, uncomment the MinIO service in `docker-compose.yml`:

```yaml
minio:
  image: minio/minio:latest
  # ... (already configured in docker-compose.yml)
```

Then update DFX environment variables:

```yaml
environment:
  - DFX_STAGING_TYPE=s3
  - S3_ENDPOINT=http://minio:9000
  - AWS_ACCESS_KEY_ID=minioadmin
  - AWS_SECRET_ACCESS_KEY=minioadmin
```

## Production Considerations

### Security

1. **Add authentication**: Place behind an API gateway
2. **Use HTTPS**: Add SSL termination at nginx
3. **Network isolation**: Use custom Docker networks
4. **Secrets management**: Use Docker secrets or external vault

### Performance

1. **Resource limits**: Set CPU and memory limits in docker-compose
2. **Volume optimization**: Use dedicated volumes for staging
3. **Connection pooling**: Configure nginx keepalive settings
4. **Query timeouts**: Adjust based on your workload

### High Availability

1. **Multi-host deployment**: Use Docker Swarm or Kubernetes
2. **External load balancer**: Use cloud load balancers
3. **Persistent storage**: Use networked storage for staging
4. **Database replication**: Share catalog across instances

## Troubleshooting

### Container won't start

```bash
# Check logs
docker-compose logs dfx1

# Verify image build
docker-compose build --no-cache
```

### Queries failing

```bash
# Check if all instances are healthy
for i in 1 2 3 4; do 
  docker exec dfx-node-$i curl -s localhost:3000/health
done

# Check nginx upstream status
docker exec dfx-loadbalancer nginx -t
```

### Performance issues

```bash
# Check resource usage
docker stats

# Increase resources
docker-compose down
# Edit docker-compose.yml to add:
# deploy:
#   resources:
#     limits:
#       cpus: '2'
#       memory: 4G
docker-compose up
```

## Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (WARNING: deletes staged data)
docker-compose down -v

# Remove images
docker-compose down --rmi all
```