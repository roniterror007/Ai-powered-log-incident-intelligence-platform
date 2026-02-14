"""
Anomaly Detection Service — scores log vectors for unusualness.

Architecture decisions:
- Uses Isolation Forest — unsupervised, no labeled data needed.
  Works by isolating observations: anomalies are isolated faster
  because they differ from the majority.
- Maintains a sliding window of recent vectors as the "baseline".
  The model retrains periodically as the baseline shifts — this handles
  concept drift (new services, schema changes).
- Operates on the embedding vectors, NOT raw text — this means semantic
  anomalies are caught (e.g., a log message that's structurally normal
  but semantically unusual for that service).
- Statistical baseline as a fast pre-filter before Isolation Forest.
- HTTP API for on-demand scoring + Kafka consumer for pipeline integration.
"""

import json
import logging
import time
import threading
from collections import deque
from typing import Optional

import numpy as np
import uvicorn
from confluent_kafka import Consumer, Producer, KafkaError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sklearn.ensemble import IsolationForest

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.config import Config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("anomaly-service")


class AnomalyDetector:
    """
    Two-stage anomaly detection:
    1. Statistical baseline — fast check using per-service mean/std of vector norms
    2. Isolation Forest — ML-based detection for vectors that pass the statistical filter

    This avoids running the full model on every log while still catching
    subtle anomalies that simple statistics miss.
    """

    def __init__(self, window_size: int = 1000, contamination: float = 0.05):
        self.window_size = window_size
        self.contamination = contamination
        self.lock = threading.Lock()

        # Sliding window of recent vectors for model training
        self.vector_window: deque[np.ndarray] = deque(maxlen=window_size)

        # Per-service baseline statistics
        self.service_stats: dict[str, ServiceBaseline] = {}

        # Isolation Forest model — retrained periodically
        self.model: Optional[IsolationForest] = None
        self.model_version = 0
        self.last_retrain = 0
        self.retrain_interval = 300  # seconds

        # Metrics
        self.total_scored = 0
        self.anomalies_detected = 0

    def score_anomaly(self, vector: list[float], service: str = "") -> float:
        """
        Score a single vector for anomaly detection.
        Returns a score between 0.0 (normal) and 1.0 (anomalous).
        """
        vec = np.array(vector, dtype=np.float32)

        # Stage 1: Statistical baseline check
        stat_score = self._statistical_score(vec, service)

        # Stage 2: Isolation Forest (if model is trained)
        ml_score = self._isolation_forest_score(vec)

        # Combined score: weighted average
        # Statistical score catches obvious outliers fast.
        # ML score catches subtle distribution anomalies.
        if ml_score is not None:
            combined = 0.4 * stat_score + 0.6 * ml_score
        else:
            combined = stat_score

        # Track the vector for future model training
        self._add_to_window(vec)

        self.total_scored += 1
        if combined > Config.ANOMALY_THRESHOLD:
            self.anomalies_detected += 1

        return float(min(1.0, max(0.0, combined)))

    def score_batch(self, vectors: list[list[float]], services: list[str]) -> list[float]:
        """Score a batch of vectors."""
        return [
            self.score_anomaly(vec, svc)
            for vec, svc in zip(vectors, services)
        ]

    def _statistical_score(self, vector: np.ndarray, service: str) -> float:
        """
        Fast statistical anomaly check.
        Compares the vector's L2 norm against the service's historical distribution.
        Vectors with unusual norms are flagged — e.g., error messages tend to have
        different embedding magnitudes than info messages.
        """
        norm = float(np.linalg.norm(vector))

        if service and service in self.service_stats:
            baseline = self.service_stats[service]
            if baseline.count >= 10:
                z_score = abs(norm - baseline.mean) / max(baseline.std, 1e-6)
                # Map z-score to [0, 1]: z=0 → 0.0, z=3 → 0.75, z=6 → 1.0
                return min(1.0, z_score / 6.0)

        # Not enough data — use global statistics from the window
        if len(self.vector_window) >= 10:
            norms = [float(np.linalg.norm(v)) for v in self.vector_window]
            mean = np.mean(norms)
            std = np.std(norms)
            z_score = abs(norm - mean) / max(std, 1e-6)
            return min(1.0, z_score / 6.0)

        # Cold start — no baseline yet, report as slightly anomalous
        return 0.3

    def _isolation_forest_score(self, vector: np.ndarray) -> Optional[float]:
        """Run Isolation Forest if the model is trained."""
        with self.lock:
            if self.model is None:
                return None

            try:
                # decision_function returns negative for anomalies
                raw_score = self.model.decision_function(vector.reshape(1, -1))[0]
                # Map to [0, 1]: more negative = more anomalous
                return float(max(0.0, min(1.0, 0.5 - raw_score)))
            except Exception as e:
                logger.warning(f"Isolation forest scoring failed: {e}")
                return None

    def _add_to_window(self, vector: np.ndarray):
        """Add vector to sliding window and update service stats."""
        self.vector_window.append(vector)
        self._maybe_retrain()

    def _update_service_baseline(self, service: str, vector: np.ndarray):
        """Update running statistics for a service."""
        if service not in self.service_stats:
            self.service_stats[service] = ServiceBaseline()
        self.service_stats[service].update(float(np.linalg.norm(vector)))

    def _maybe_retrain(self):
        """Retrain the Isolation Forest if enough new data has arrived."""
        now = time.time()
        if (
            now - self.last_retrain < self.retrain_interval
            or len(self.vector_window) < 100
        ):
            return

        # Retrain in the current thread — fast enough for ~1000 vectors
        self._retrain()

    def _retrain(self):
        """Retrain the Isolation Forest on the current window."""
        with self.lock:
            try:
                X = np.array(list(self.vector_window))
                model = IsolationForest(
                    n_estimators=100,
                    contamination=self.contamination,
                    random_state=42,
                    n_jobs=-1,
                )
                model.fit(X)
                self.model = model
                self.model_version += 1
                self.last_retrain = time.time()
                logger.info(
                    f"Model retrained: version={self.model_version}, "
                    f"samples={len(X)}"
                )
            except Exception as e:
                logger.error(f"Retrain failed: {e}")


class ServiceBaseline:
    """Welford's online algorithm for running mean and variance."""

    def __init__(self):
        self.count = 0
        self.mean = 0.0
        self.m2 = 0.0

    def update(self, value: float):
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

    @property
    def std(self) -> float:
        if self.count < 2:
            return 0.0
        return float(np.sqrt(self.m2 / (self.count - 1)))


# --- Kafka Worker ---

class AnomalyWorker:
    """
    Consumes enriched logs (with embeddings), scores anomalies,
    updates the log entries, and publishes back.

    Operates on the enriched topic — reads and writes to the same topic
    is avoided; instead, logs flow through: normalized → embedding → enriched.
    The anomaly score is added inline during the embedding stage by calling
    the HTTP API, or as a separate consumer that reads enriched logs and
    updates OpenSearch directly.
    """

    def __init__(self, detector: AnomalyDetector):
        self.detector = detector

        self.consumer = Consumer({
            "bootstrap.servers": Config.KAFKA_BROKERS,
            "group.id": f"{Config.KAFKA_CONSUMER_GROUP}-anomaly",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        self.consumer.subscribe([Config.KAFKA_ENRICHED_TOPIC])

        logger.info("Anomaly worker initialized")

    def run(self):
        """Process enriched logs and score anomalies."""
        logger.info("Anomaly worker started")
        while True:
            messages = self.consumer.consume(num_messages=64, timeout=0.1)
            if not messages:
                time.sleep(0.01)
                continue

            for msg in messages:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error(f"Kafka error: {msg.error()}")
                    continue

                try:
                    log_entry = json.loads(msg.value().decode("utf-8"))
                    embedding = log_entry.get("embedding")
                    if embedding:
                        score = self.detector.score_anomaly(
                            embedding,
                            service=log_entry.get("service", ""),
                        )
                        log_entry["anomaly_score"] = score

                        if score > Config.ANOMALY_THRESHOLD:
                            logger.warning(
                                f"Anomaly detected: service={log_entry.get('service')}, "
                                f"score={score:.3f}, msg={log_entry.get('normalized_message', '')[:80]}"
                            )
                except Exception as e:
                    logger.error(f"Processing error: {e}")

            self.consumer.commit()


# --- HTTP API ---

app = FastAPI(title="Anomaly Detection Service", version="1.0.0")
_detector: Optional[AnomalyDetector] = None


class ScoreRequest(BaseModel):
    vectors: list[list[float]]
    services: list[str] = []


class ScoreResponse(BaseModel):
    scores: list[float]
    threshold: float
    model_version: int


@app.on_event("startup")
def startup():
    global _detector
    _detector = AnomalyDetector(
        window_size=Config.ANOMALY_WINDOW_SIZE,
        contamination=Config.ANOMALY_CONTAMINATION,
    )


@app.post("/score", response_model=ScoreResponse)
def score(req: ScoreRequest):
    """Score vectors for anomaly detection."""
    if not _detector:
        raise HTTPException(status_code=503, detail="Detector not initialized")
    if len(req.vectors) > 256:
        raise HTTPException(status_code=400, detail="Max 256 vectors per request")

    services = req.services if req.services else [""] * len(req.vectors)
    if len(services) != len(req.vectors):
        raise HTTPException(status_code=400, detail="vectors and services must have same length")

    scores = _detector.score_batch(req.vectors, services)

    return ScoreResponse(
        scores=scores,
        threshold=Config.ANOMALY_THRESHOLD,
        model_version=_detector.model_version,
    )


@app.get("/health")
def health():
    return {
        "status": "healthy",
        "service": "anomaly-detection",
        "model_version": _detector.model_version if _detector else 0,
        "total_scored": _detector.total_scored if _detector else 0,
        "anomalies_detected": _detector.anomalies_detected if _detector else 0,
        "window_size": len(_detector.vector_window) if _detector else 0,
    }


if __name__ == "__main__":
    # Start Kafka worker in background
    def run_worker():
        detector = AnomalyDetector(
            window_size=Config.ANOMALY_WINDOW_SIZE,
            contamination=Config.ANOMALY_CONTAMINATION,
        )
        worker = AnomalyWorker(detector)
        worker.run()

    worker_thread = threading.Thread(target=run_worker, daemon=True)
    worker_thread.start()

    uvicorn.run(app, host="0.0.0.0", port=Config.ANOMALY_PORT, log_level="info")
