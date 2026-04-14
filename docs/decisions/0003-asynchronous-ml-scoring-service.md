# ADR 0003: Asynchronous Python ML Scoring Service vs In-Process Go Inference

## Status
Accepted

## Context
ClickGuard uses a machine learning model (Isolation Forest anomaly detector with calibrated scoring) in conjunction with deterministic rules to detect invalid clicks and sophisticated bot patterns.

We evaluated two architectural approaches:
1. **In-process Go inference** (e.g., ONNX Runtime via CGO or pure-Go decision tree port).
2. **Dedicated Python microservice (FastAPI)** running asynchronously off the stream consumer.

## Decision
We chose a **dedicated Python FastAPI microservice** invoked asynchronously by the Go stream consumer, combined with an in-memory circuit breaker and deterministic fallback.

### Rationale
1. **Data Science Ecosystem Integration:** Scikit-learn, joblib, and Python tooling provide mature training, calibration, drift detection, and retrain pipeline support. Decoupling the model service allows data scientists to iterate and deploy new model artifacts without recompiling the Go pipeline.
2. **Ingestion Isolation:** The Go HTTP ingestion service is strictly decoupled from the ML scoring service via Redis Streams. Under no circumstances can high ML inference latency or a Python process crash stall public event ingestion.
3. **Resilience & Circuit Breaking:** The Go consumer communicates with the ML scoring service using vectorized batch requests with an aggressive timeout (150ms). If the ML service is unreachable or degraded, the Go consumer trips a circuit breaker and falls back to deterministic rule scoring, emitting metric alerts without dropping clicks.
4. **Independent Scaling:** Go ingestion/consumer workers are lightweight and I/O-bound, while Python ML inference is CPU/memory-bound. Separating them allows independent auto-scaling based on CPU vs I/O pressure.

## Consequences
- **Positive:**
  - Complete isolation between HTTP ingestion availability and ML compute latency.
  - Zero CGO / native binary linking complexity in the Go codebase.
  - Clean separation of concerns between data engineering and data science.
- **Negative / Trade-offs:**
  - Network hop between Go consumer and FastAPI adds ~1–3ms of batch network overhead.
  - Extra service to deploy, monitor, and configure in Docker Compose / Kubernetes.
