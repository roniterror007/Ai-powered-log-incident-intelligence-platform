Log & Incident Intelligence — 1‑Page Summary

Problem:
- Aggregate, normalize, and analyze application logs to detect incidents and surface insights.

Architecture (simple):
- logs.raw -> normalizer -> logs.enriched -> aggregator -> OpenSearch / Qdrant

Mermaid diagram:

```mermaid
flowchart LR
  A[logs.raw] --> B[Normalizer]
  B --> C[logs.enriched]
  C --> D[Aggregator]
  D --> E[OpenSearch]
  D --> F[Qdrant]
```

Key decisions:
- Lightweight Go services for ingestion, normalization, aggregation.
- Kafka (Redpanda) topics for streaming: `logs.raw`, `logs.enriched`.
- OpenSearch for search; Qdrant for vector storage and similarity.
- Local dev: consumer `PollBatch()` is intentionally stubbed (no real message consumption).

What is stubbed locally:
- The Kafka consumer in `internal/kafka/consumer.go` returns empty batches to keep local dev simple. This means end-to-end flows and metrics tied to consumption will not advance in local mode.

Metrics (what I added):
- Basic Prometheus metrics exposed by services:
  - Counter: `logintel_messages_processed_total`
  - Histogram: `logintel_processing_latency_seconds`
- Normalizer exposes `/metrics` on port `:9100` after the recent changes.
- To verify locally (after rebuild & run): `curl http://localhost:9100/metrics`

What works in production:
- With real Kafka and deployed services the full pipeline ingests logs, normalizes, aggregates, indexes to OpenSearch, and upserts vectors to Qdrant.

Next steps for demo:
- Rebuild and run the `normalizer` service so the `/metrics` endpoint is available: `docker-compose build --no-cache normalizer && docker-compose up -d normalizer`
- (Optional) Instrument `aggregator` the same way and point Prometheus to scrape both endpoints.

Contact:
- See full README for setup and design details.
