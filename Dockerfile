# Build stage
FROM rust:1.85-slim as builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Create app directory
WORKDIR /app

# Copy Cargo files first for better caching
COPY Cargo.toml Cargo.lock ./

# Copy source code
COPY src ./src

# Build the application in release mode
RUN cargo build --release

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -m -u 1000 -s /bin/bash dfx

# Create necessary directories
RUN mkdir -p /app/data /app/staging /app/catalog && \
    chown -R dfx:dfx /app

WORKDIR /app

# Copy the binary from builder
COPY --from=builder /app/target/release/dfx /usr/local/bin/dfx

# Create config directory and copy default config
RUN mkdir -p /app/config
COPY --chown=dfx:dfx config/default.yaml /app/config/

# Switch to non-root user
USER dfx

# Environment variables
ENV RUST_LOG=info
ENV DFX_PORT=3000
ENV DFX_HOST=0.0.0.0
ENV DFX_CATALOG_PATH=sqlite:///app/catalog/dfx.db
ENV DFX_STAGING_PATH=/app/staging

# Expose port
EXPOSE 3000

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:3000/health || exit 1

# Run the server
ENTRYPOINT ["dfx"]
CMD ["--config", "/app/config/default.yaml", "--log-level", "info"]