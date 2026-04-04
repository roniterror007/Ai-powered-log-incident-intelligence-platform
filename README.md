# AI-Powered Log & Incident Intelligence Platform

A distributed event-driven system that ingests server logs reliably, normalizes messages, detects anomalies through AI embeddings, and automatically clusters related errors into actionable incidents using semantic similarity search.

## Overview

**Problem Statement**: Traditional log management systems are reactive. Operators define rules ("CPU > 80%", "error count > 10") that either fire constantly (false positives) or miss important patterns (false negatives). Meanwhile, related errors across services go unconnected.

**Solution**: This platform flips the paradigm. Logs are ingested asynchronously into a durable queue, normalized to expose patterns hidden by timestamps and IDs, enriched with semantic embeddings, and clustered into incidents based on meaning rather than string matching. Similar database errors across the payment, orders, and auth services automatically group into one incident: "Database connectivity issue."

**Result**: Fewer alerts, better signal-to-noise ratio, and incident context that reduces on-call cognitive load.

## Architecture

```
HTTP/gRPC API (Port 8080)
        │
        ├─→ Schema Validation
        ├─→ Backpressure Control (reject if queue > threshold)
        │
        ▼
    Kafka (logs.raw)
        │
        ├─→ [Durable: messages replicated, offset committed after processing]
        │
        ▼
    Normalizer Workers (Go, 2 replicas, scale by topic partition count)
        │
        ├─→ Regex: remove timestamps, IPs, UUIDs, numeric values
        ├─→ Goal: exact message match reveals patterns
        │
        ▼
    Kafka (logs.enriched)
        │
        ├─────────────────┬──────────────────┐
        │                 │                  │
        ▼                 ▼                  ▼
    Aggregator      Embedding Service   Anomaly Service
    (Go)            (Python + Redis)     (Python)
        │                 │                  │
        └─────────────────┴──────────────────┘
                │
                ├─→ Store in OpenSearch (full-text searchable)
                ├─→ Store in Qdrant (vector searchable)
                ├─→ Cluster similar errors into incidents
                │
                ▼
        Query API (Port 8090)
            │
            ├─→ /api/v1/incidents (list with clustering)
            ├─→ /api/v1/search (keyword + semantic)
            └─→ /health (dependency status)
```

## Core Design Principles

### 1. **Logs Are Never Dropped**
- HTTP API returns 202 Accepted immediately (async processing)
- Kafka is the system of record: every log is persisted
- Consumer offsets only commit after downstream success
- If aggregator crashes, logs in Kafka are replayed
- **Cost**: Eventual consistency (100ms–2s latency), not real-time

### 2. **AI Is Off the Hot Path**
- Ingestion (Go) publishes to Kafka with zero embeddings computed
- Embedding and anomaly detection are async consumers downstream
- If embedding service is slow or down, logs still flow and land in storage
- System degrades gracefully; core pipeline never blocked by ML
- **Architecture**: Decoupling via Kafka topics, not RPC calls

### 3. **Semantic Clustering Over Rule Engines**
- Incidents formed by cosine similarity (threshold: 0.85) on embeddings, not regex
- Two errors with different wording but same meaning cluster together
  - "DB connection timeout" (payment service)
  - "Connection refused by database" (orders service)
  - → Single incident, not two
- **Advantage**: Scales to new error types without rule authoring

### 4. **Normalized Messages Expose Patterns**
- Raw: `"Connection to database 10.0.1.50 timed out at 2pm yesterday"`
- Normalized: `"Connection to database <IP> timed out at <TIMESTAMP>"`
- Exact string match now possible; deduplication obvious
- **Implementation**: Regex replacement (UUID→<UUID>, IP→<IP>, timestamp→<TIMESTAMP>, numbers→<NUM>)

### 5. **Kafka Is the System Backbone**
- Decouples source from processing: ingest doesn't wait for normalization
- Enables both batch replay and real-time streaming
- Provides ordering per partition: logs from same service maintain sequence
- Supports monitoring: can inspect topic messages to verify pipeline state

## Data Flow: End-to-End Example

### Step 1: Ingestion
```json
POST /api/v1/logs

{
  "logs": [
    {
      "timestamp": "2024-02-14T10:30:45Z",
      "service": "payment",
      "severity": "ERROR",
      "message": "Failed to connect to database 192.168.1.50:5432 after 30000ms",
      "trace_id": "req-abc-123",
      "host": "prod-1"
    }
  ]
}

Response: 202 Accepted
{"accepted": 2, "status": "queued"}
```

### Step 2: Normalization

**Consumer**: Normalizer (subscribed to `logs.raw`)
- Input: "Failed to connect to database 192.168.1.50:5432 after 30000ms"
- Regex replacements: IPs → <IP>, numbers → <NUM>, timestamps → <TIMESTAMP>
- Output: "Failed to connect to database <IP>:<NUM> after <NUM>ms"
- Publish to: logs.enriched (Kafka)

### Step 3-4: Enrichment & Aggregation

**Embedding Service (Python)**: Cache-backed sentence-transformer (384-dim vectors)

**Aggregator (Go)**: Consumes enriched logs, clusters by cosine similarity (threshold: 0.85)

Example: "DB connection timeout" + "DB connection refused" → ONE incident

### Step 5: Querying

```bash
curl http://localhost:8090/api/v1/incidents
{
  "count": 1,
  "incidents": [
    {
      "incident_id": "incident-2024-02-14-db-conn",
      "services": ["payment", "orders"],
      "severity": "ERROR",
      "log_count": 2
    }
  ]
}
```

## Failure Handling

| ComponentFails | Behavior | Recovery |
|---|---|---|
| Kafka | Ingest API returns 503 | Replication in prod; messages safe |
| Normalizer | Messages accumulate | Consumer group rebalances |
| Embedding | Logs without embeddings | Circuit breaker fallback |
| Qdrant | Keyword search only | OpenSearch fallback |
| OpenSearch | Can't write incidents | Logs safe in Kafka; replay later |

**Philosophy**: Prioritize log storage over search. Data never lost.

## Running Locally

```bash
cd deploy/docker
docker-compose up -d
```

Send test logs:
```bash
curl -X POST http://localhost:8080/api/v1/logs \
  -H "Content-Type: application/json" \
  -d '{"logs": [{"timestamp": "2024-02-14T10:30:45Z", "service": "payment", "severity": "ERROR", "message": "Database timeout", "trace_id": "t1", "host": "node-1"}]}'
```

## Design Rationale: Why These Choices?

### Kafka over Direct RPC
- Decoupling: ingest doesn't wait for normalizer
- Durability: messages replayed after crashes
- Monitoring: inspect topics for debugging
- Scalability: consumers scale independently

### Vector Similarity over Rules
- New error types auto-cluster (no rule authoring)
- "DB timeout" ≠ "connection refused" as strings, but vectors are similar

### Async AI, Not Inline
- Sync: 50ms latency; Async: 5ms + eventual enrichment
- Ingest latency matters; AI is optional

### NoSQL (OpenSearch/Qdrant) over PostgreSQL
- Incidents ephemeral (memory + external index)
- OpenSearch: text search; Qdrant: similarity search
- Trade-off: no ACID; eventual consistency OK for logs

### Normalized Messages Before Embedding
- "DB timeout after 5000ms" → "DB timeout after <NUM>ms" (same embedding)
- Better clustering through pattern exposure

## Local Consumer Is Intentionally Stubbed

[internal/kafka/consumer.go](internal/kafka/consumer.go#L67-L85): Kafka polling STUBBED for development. `PollBatch()` returns empty immediately.

**Why**: Testing API and architecture doesn't require consuming. Production integrates `confluent-kafka-go` with real brokers.

## Engineering Concepts Demonstrated

### Distributed Systems  
- Event sourcing (Kafka = event store)
- CQRS (ingest ≠ query)
- Eventual consistency

### Scalability
- Partition-based parallelism (scale by adding consumers)
- Stateless services (safe to restart)
- Caching deduplication (Redis, 60-80% hit rate typical)

### Reliability
- Backpressure (reject rather than lose)
- Circuit breakers (degrade gracefully)
- Health checks (route away from unhealthy)

### Data Engineering
- Schema validation (downstream compatibility)
- Idempotency (safe replay)
- Deduplication (normalize + cache)

```
├── cmd/
│   ├── ingest/          # HTTP + OTEL log ingestion server
│   ├── normalizer/      # Kafka consumer: normalize log messages
│   ├── aggregator/      # Kafka consumer: cluster + store
│   └── api/             # Query API server
├── internal/
│   ├── models/          # Shared data types (RawLog, Incident, etc.)
│   ├── ingestion/       # HTTP handlers, OTEL receiver
│   ├── normalization/   # Regex-based message normalization
│   ├── aggregation/     # Semantic incident clustering
│   ├── kafka/           # Producer + consumer wrappers
│   ├── cache/           # Redis embedding cache
│   ├── search/          # OpenSearch client
│   ├── vectordb/        # Qdrant vector store client
│   └── health/          # Health check aggregator
├── pkg/
│   ├── backpressure/    # Adaptive backpressure controller
│   └── circuitbreaker/  # Circuit breaker for external deps
├── ai-services/
│   ├── embedding/       # Python: sentence-transformer embeddings
│   ├── anomaly/         # Python: Isolation Forest anomaly detection
│   └── shared/          # Shared Python config
├── deploy/
│   ├── docker/          # Dockerfiles + docker-compose
│   └── kafka/           # Topic creation scripts
└── config/              # Configuration + env example
```

## Running

### Prerequisites
- Docker & Docker Compose
- Go 1.22+ (for local development)
- Python 3.11+ (for local development)

## Interview Demo Runbook (Windows)

Use these commands to make the demo stable and repeatable.

### 1. One-command preflight

From the repository root:

```powershell
.\interview-preflight.ps1
```

This script:
- starts the Docker stack,
- waits for `8080` and `8090` health endpoints,
- sends a warm-up ingestion request,
- verifies incidents, full-text search, and semantic search.

### 2. Send demo requests

Open [debug-requests.http](debug-requests.http) and click `Send Request` for:
- `POST http://localhost:8080/api/v1/logs`
- `GET http://localhost:8090/api/v1/incidents`
- `POST http://localhost:8090/api/v1/search`
- `POST http://localhost:8090/api/v1/search/semantic`

### 3. Watch live logs

```powershell
.\watch-logs.ps1 ingest
```

Optional:

```powershell
.\watch-logs.ps1 normalizer
.\watch-logs.ps1 aggregator
.\watch-logs.ps1 all
```

### 4. Cleanup

```powershell
cd deploy/docker
docker compose down -v
```

## FAQ: Why `accepted` and `count` are different

- `accepted` in ingestion response is per request (how many logs were queued in that call).
- `count` in incidents response is cumulative current incident state.

Example: one request can return `{"accepted": 2}`, while incidents can show `{"count": 9}` because those incidents include previously processed logs.

### Quick Start
```bash
cd deploy/docker
docker-compose up -d
```

This starts all infrastructure (Redpanda, OpenSearch, Qdrant, Redis) and all services.

### Send Test Logs
```bash
curl -X POST http://localhost:8080/api/v1/logs \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "service": "payment",
        "severity": "error",
        "message": "Connection to database timed out after 30000ms on host db-primary-01"
      },
      {
        "service": "orders",
        "severity": "error",
        "message": "Failed to connect to PostgreSQL at 10.0.1.50:5432 - connection refused"
      },
      {
        "service": "auth",
        "severity": "info",
        "message": "User login successful for user_id=abc123"
      }
    ]
  }'
```

### Query Logs
```bash
# Full-text search
curl -X POST http://localhost:8090/api/v1/search \
  -H "Content-Type: application/json" \
  -d '{"query": "database timeout", "severity": "error"}'

# Semantic search (finds similar meaning, not just keywords)
curl -X POST http://localhost:8090/api/v1/search/semantic \
  -H "Content-Type: application/json" \
  -d '{"text": "database connection problems", "top_k": 10}'

# View incidents
curl http://localhost:8090/api/v1/incidents
```

### Health Check
```bash
curl http://localhost:8090/health
```

## Scaling

| Component | How to Scale | Why |
|-----------|-------------|-----|
| Ingestion | Add replicas behind load balancer | Stateless HTTP server |
| Normalizer | Add Kafka consumer instances (up to partition count) | Stateless, partition-parallel |
| Embedding | Add replicas with Redis cache sharing | CPU-bound, cache reduces load |
| Anomaly | Add replicas (each maintains own window) | Independent scoring |
| Aggregator | Scale with Kafka partitions | Partition-affine clustering |
| OpenSearch | Add data nodes, increase shards | Native horizontal scaling |
| Qdrant | Add nodes, enable sharding | Built-in distributed mode |

### Kafka Partitioning Strategy
- Topics have 6 partitions by default
- Log service name is used as the Kafka key → logs from the same service land on the same partition
- This preserves ordering per-service and enables partition-affine processing

## Trade-offs

1. **Eventual Consistency** — Logs are available in OpenSearch/Qdrant after pipeline processing (~100ms-2s). Not suitable for real-time debugging of in-flight requests.

2. **Embedding Model Size** — `all-MiniLM-L6-v2` (384-dim) is chosen for speed over accuracy. For higher quality, swap to `all-mpnet-base-v2` (768-dim) at ~3x latency cost.

3. **Anomaly Cold Start** — The Isolation Forest needs ~100 vectors before it starts scoring accurately. During cold start, only statistical baseline scoring is available.

4. **Incident Clustering Threshold** — The 0.75 cosine similarity threshold may over- or under-group depending on log diversity. Tune per deployment.

5. **No Persistent Incident Store** — Active incidents are held in memory by the aggregator. For production, back this with a database (PostgreSQL recommended).

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Ingestion & APIs | Go (Gin) | High-throughput HTTP, low latency |
| Embeddings | Python (sentence-transformers) | ML model ecosystem |
| Anomaly Detection | Python (scikit-learn) | Isolation Forest, statistical methods |
| Streaming | Kafka / Redpanda | Durable message queue, partitioned scaling |
| Text Search | OpenSearch | Full-text search, aggregations |
| Vector Search | Qdrant | Cosine similarity, HNSW indexing |
| Cache | Redis | Embedding deduplication, LRU eviction |
| Observability | OpenTelemetry | Structured logging, tracing context |
