"""
Embedding Service — generates dense vector representations of log messages.

Architecture decisions:
- Uses sentence-transformers (all-MiniLM-L6-v2) — 384-dim vectors, ~14ms/batch on CPU.
  Small enough to run without GPU, accurate enough for log similarity.
- Batch processing via Kafka consumer — never on the ingestion hot path.
- Redis cache for repeated messages — 60-80% of logs are duplicates.
- Exposes HTTP API for on-demand embedding (used by semantic search API).
- If this service goes down, logs still flow — they just won't have embeddings.
"""

import hashlib
import json
import logging
import time
from typing import Optional

import numpy as np
import redis
import uvicorn
from confluent_kafka import Consumer, Producer, KafkaError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sentence_transformers import SentenceTransformer

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.config import Config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("embedding-service")

# --- Model ---

class EmbeddingModel:
    """Wraps sentence-transformers with batching and caching."""

    def __init__(self, model_name: str, cache_client: Optional[redis.Redis] = None, cache_ttl: int = 3600):
        logger.info(f"Loading embedding model: {model_name}")
        self.model = SentenceTransformer(model_name)
        self.dimension = self.model.get_sentence_embedding_dimension()
        self.cache = cache_client
        self.cache_ttl = cache_ttl
        self._hits = 0
        self._misses = 0
        logger.info(f"Model loaded. Dimension: {self.dimension}")

    def generate_embedding(self, text: str) -> list[float]:
        """Generate embedding for a single text. Checks cache first."""
        cached = self._cache_get(text)
        if cached is not None:
            self._hits += 1
            return cached

        self._misses += 1
        vector = self.model.encode([text], normalize_embeddings=True)[0].tolist()
        self._cache_set(text, vector)
        return vector

    def generate_embeddings_batch(self, texts: list[str]) -> list[list[float]]:
        """
        Batch embedding with cache-aware optimization.
        1. Check cache for all texts
        2. Only compute embeddings for cache misses
        3. Store new embeddings in cache
        """
        results = [None] * len(texts)
        uncached_indices = []
        uncached_texts = []

        # Check cache for each text
        for i, text in enumerate(texts):
            cached = self._cache_get(text)
            if cached is not None:
                results[i] = cached
                self._hits += 1
            else:
                uncached_indices.append(i)
                uncached_texts.append(text)
                self._misses += 1

        # Batch-encode only uncached texts
        if uncached_texts:
            vectors = self.model.encode(
                uncached_texts,
                normalize_embeddings=True,
                batch_size=Config.EMBEDDING_BATCH_SIZE,
                show_progress_bar=False,
            ).tolist()

            for idx, vector in zip(uncached_indices, vectors):
                results[idx] = vector
                self._cache_set(texts[idx], vector)

        return results

    def _cache_key(self, text: str) -> str:
        return f"emb:{hashlib.sha256(text.encode()).hexdigest()[:32]}"

    def _cache_get(self, text: str) -> Optional[list[float]]:
        if self.cache is None:
            return None
        try:
            data = self.cache.get(self._cache_key(text))
            if data:
                return json.loads(data)
        except redis.RedisError as e:
            logger.warning(f"Cache get error: {e}")
        return None

    def _cache_set(self, text: str, vector: list[float]):
        if self.cache is None:
            return
        try:
            self.cache.setex(
                self._cache_key(text),
                self.cache_ttl,
                json.dumps(vector),
            )
        except redis.RedisError as e:
            logger.warning(f"Cache set error: {e}")

    @property
    def cache_stats(self) -> dict:
        total = self._hits + self._misses
        return {
            "hits": self._hits,
            "misses": self._misses,
            "hit_rate": self._hits / total if total > 0 else 0,
        }


# --- Kafka Worker ---

class EmbeddingWorker:
    """
    Consumes normalized logs from Kafka, generates embeddings,
    publishes enriched logs back to Kafka.
    """

    def __init__(self, model: EmbeddingModel, batch_size: int = 64):
        self.model = model
        self.batch_size = batch_size

        self.consumer = Consumer({
            "bootstrap.servers": Config.KAFKA_BROKERS,
            "group.id": f"{Config.KAFKA_CONSUMER_GROUP}-embedding",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 300000,
        })
        self.consumer.subscribe([Config.KAFKA_NORMALIZED_TOPIC])

        self.producer = Producer({
            "bootstrap.servers": Config.KAFKA_BROKERS,
            "compression.type": "lz4",
            "linger.ms": 5,
        })

        logger.info("Embedding worker initialized")

    def run(self):
        """Main processing loop — polls, embeds, publishes."""
        logger.info("Embedding worker started")
        while True:
            batch = self._poll_batch()
            if not batch:
                time.sleep(0.01)
                continue

            start = time.time()
            self._process_batch(batch)
            latency = time.time() - start

            logger.info(
                f"Processed batch: {len(batch)} logs, "
                f"latency={latency:.3f}s, "
                f"cache={self.model.cache_stats}"
            )

    def _poll_batch(self) -> list[dict]:
        """Poll up to batch_size messages from Kafka."""
        messages = self.consumer.consume(num_messages=self.batch_size, timeout=0.1)
        batch = []
        for msg in messages:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Kafka error: {msg.error()}")
                continue
            try:
                log_entry = json.loads(msg.value().decode("utf-8"))
                batch.append(log_entry)
            except json.JSONDecodeError as e:
                logger.error(f"Failed to decode message: {e}")
        return batch

    def _process_batch(self, batch: list[dict]):
        """Generate embeddings for a batch and publish enriched logs."""
        texts = [log.get("normalized_message", log.get("raw_message", "")) for log in batch]
        embeddings = self.model.generate_embeddings_batch(texts)

        for log_entry, embedding in zip(batch, embeddings):
            log_entry["embedding"] = embedding

            self.producer.produce(
                Config.KAFKA_ENRICHED_TOPIC,
                key=log_entry.get("service", "unknown").encode("utf-8"),
                value=json.dumps(log_entry).encode("utf-8"),
            )

        self.producer.flush()
        self.consumer.commit()


# --- HTTP API ---

app = FastAPI(title="Embedding Service", version="1.0.0")

# Global model instance — loaded once at startup
_model: Optional[EmbeddingModel] = None


class EmbedRequest(BaseModel):
    texts: list[str]


class EmbedResponse(BaseModel):
    embeddings: list[list[float]]
    dimension: int
    cached: int


@app.on_event("startup")
def startup():
    global _model
    cache_client = None
    try:
        cache_client = redis.Redis(
            host=Config.REDIS_ADDR,
            port=Config.REDIS_PORT,
            password=Config.REDIS_PASSWORD or None,
            db=Config.REDIS_DB,
            decode_responses=False,
            socket_timeout=2,
        )
        cache_client.ping()
        logger.info("Redis cache connected")
    except redis.RedisError as e:
        logger.warning(f"Redis unavailable, running without cache: {e}")
        cache_client = None

    _model = EmbeddingModel(Config.EMBEDDING_MODEL, cache_client, Config.CACHE_TTL_SECONDS)


@app.post("/embed", response_model=EmbedResponse)
def embed(req: EmbedRequest):
    """Generate embeddings for a list of texts."""
    if not _model:
        raise HTTPException(status_code=503, detail="Model not loaded")
    if len(req.texts) > 256:
        raise HTTPException(status_code=400, detail="Max 256 texts per request")

    before_hits = _model._hits
    embeddings = _model.generate_embeddings_batch(req.texts)
    cached_count = _model._hits - before_hits

    return EmbedResponse(
        embeddings=embeddings,
        dimension=_model.dimension,
        cached=cached_count,
    )


@app.get("/health")
def health():
    return {
        "status": "healthy",
        "service": "embedding",
        "model": Config.EMBEDDING_MODEL,
        "cache_stats": _model.cache_stats if _model else {},
    }


if __name__ == "__main__":
    import threading

    # Start Kafka worker in background thread
    def run_worker():
        try:
            cache_client = redis.Redis(
                host=Config.REDIS_ADDR, port=Config.REDIS_PORT,
                password=Config.REDIS_PASSWORD or None, db=Config.REDIS_DB,
                decode_responses=False, socket_timeout=2,
            )
            cache_client.ping()
        except redis.RedisError:
            cache_client = None

        model = EmbeddingModel(Config.EMBEDDING_MODEL, cache_client, Config.CACHE_TTL_SECONDS)
        worker = EmbeddingWorker(model)
        worker.run()

    worker_thread = threading.Thread(target=run_worker, daemon=True)
    worker_thread.start()

    # Start HTTP API
    uvicorn.run(app, host="0.0.0.0", port=Config.EMBEDDING_PORT, log_level="info")
