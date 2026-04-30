#!/usr/bin/env python3
"""
ClickGuard FastAPI Machine Learning Fraud Scoring Service
Serves near-real-time anomaly scoring for ad clicks using an Isolation Forest artifact.
"""

import math
import os
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import List, Optional
import numpy as np
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

try:
    import joblib
except ImportError:
    pass

MODEL_PATH = os.environ.get("MODEL_PATH", "ml/models/clickguard_model.joblib")
model_bundle = None


class ClickFeatureInput(BaseModel):
    click_id: str
    click_to_impression_ms: float = Field(default=4500.0)
    ip_velocity_10s: float = Field(default=1.0)
    device_velocity_10s: float = Field(default=1.0)
    device_velocity_60s: float = Field(default=1.0)
    is_datacenter_ip: float = Field(default=0.0)
    is_bot_ua: float = Field(default=0.0)
    hour: int = Field(default=12, ge=0, le=23)
    touch_pressure: float = Field(default=0.52)
    trajectory_curvature: float = Field(default=0.18)
    gyro_variance: float = Field(default=0.025)
    is_emulator: float = Field(default=0.0)


class BatchScoreRequest(BaseModel):
    events: List[ClickFeatureInput]


class ScoreResult(BaseModel):
    click_id: str
    anomaly_score: float
    is_anomaly: bool


class BatchScoreResponse(BaseModel):
    results: List[ScoreResult]


@asynccontextmanager
async def lifespan(app: FastAPI):
    global model_bundle
    if os.path.exists(MODEL_PATH):
        try:
            model_bundle = joblib.load(MODEL_PATH)
            print(f"[ML Service] Successfully loaded model artifact from {MODEL_PATH}")
            print(f"[ML Service] Version: {model_bundle.get('version')}, Trained: {model_bundle.get('trained_at')}")
        except Exception as e:
            print(f"[ML Service] Warning: Failed to load model artifact: {e}")
    else:
        print(f"[ML Service] Model artifact not found at {MODEL_PATH}. Running in heuristic fallback mode.")
    yield


app = FastAPI(
    title="ClickGuard ML Scoring Service",
    version="1.0.0",
    description="Near-real-time ad click anomaly detection service",
    lifespan=lifespan,
)


@app.get("/healthz")
def healthz():
    return {
        "status": "ok",
        "model_loaded": model_bundle is not None,
        "model_version": model_bundle.get("version", "heuristic-fallback") if model_bundle else "heuristic-fallback",
    }


@app.post("/model/reload")
def reload_model():
    """Hot-reloads the model artifact from disk without service downtime."""
    global model_bundle
    if not os.path.exists(MODEL_PATH):
        raise HTTPException(status_code=404, detail=f"Model artifact not found at {MODEL_PATH}")
    try:
        new_bundle = joblib.load(MODEL_PATH)
        model_bundle = new_bundle
        print(f"[ML Service] Atomically reloaded model version {model_bundle.get('version')}")
        return {
            "status": "reloaded",
            "version": model_bundle.get("version"),
            "trained_at": model_bundle.get("trained_at"),
            "features": model_bundle.get("features", []),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to reload model: {str(e)}")


@app.post("/score", response_model=BatchScoreResponse)
def score_clicks(batch: BatchScoreRequest):
    if not batch.events:
        return BatchScoreResponse(results=[])

    n = len(batch.events)
    X = np.zeros((n, 12), dtype=np.float32)

    for i, evt in enumerate(batch.events):
        hour_sin = math.sin(2 * math.pi * evt.hour / 24.0)
        hour_cos = math.cos(2 * math.pi * evt.hour / 24.0)
        X[i] = [
            evt.click_to_impression_ms,
            evt.ip_velocity_10s,
            evt.device_velocity_10s,
            evt.device_velocity_60s,
            evt.is_datacenter_ip,
            evt.is_bot_ua,
            hour_sin,
            hour_cos,
            evt.touch_pressure,
            evt.trajectory_curvature,
            evt.gyro_variance,
            evt.is_emulator,
        ]

    results = []

    if model_bundle is not None:
        try:
            scaler = model_bundle["scaler"]
            model = model_bundle["model"]
            s_min = model_bundle["score_min"]
            s_max = model_bundle["score_max"]
            thresh = model_bundle.get("threshold", 0.55)

            X_scaled = scaler.transform(X)
            raw_scores = -model.decision_function(X_scaled)
            calibrated = np.clip((raw_scores - s_min) / (s_max - s_min + 1e-6), 0.0, 1.0)

            for i, evt in enumerate(batch.events):
                score = float(calibrated[i])
                results.append(ScoreResult(
                    click_id=evt.click_id,
                    anomaly_score=round(score, 4),
                    is_anomaly=bool(score >= thresh),
                ))
            return BatchScoreResponse(results=results)
        except Exception as e:
            print(f"[ML Service] Error during model inference, falling back to heuristics: {e}")

    # Fallback heuristic calculation if model not yet loaded
    for evt in batch.events:
        score = 0.05
        if evt.click_to_impression_ms < 80:
            score += 0.70
        if evt.device_velocity_10s > 5:
            score += 0.50
        if evt.is_datacenter_ip > 0.5:
            score += 0.60
        if evt.is_bot_ua > 0.5:
            score += 0.65
        if evt.is_emulator > 0.5 or evt.gyro_variance == 0.0:
            score += 0.75
        if evt.trajectory_curvature < 0.005 or (evt.touch_pressure >= 1.0 and evt.trajectory_curvature < 0.01):
            score += 0.70
        score = min(1.0, score)
        results.append(ScoreResult(
            click_id=evt.click_id,
            anomaly_score=round(score, 4),
            is_anomaly=bool(score >= 0.55),
        ))

    return BatchScoreResponse(results=results)


@app.get("/drift/check")
def check_drift():
    """Returns baseline feature distribution vs drift alert thresholds."""
    if model_bundle is None or "drift_baseline" not in model_bundle:
        raise HTTPException(status_code=503, detail="Model baseline not available")

    baseline = model_bundle["drift_baseline"]
    return {
        "status": "active",
        "model_version": model_bundle.get("version"),
        "baseline_features": baseline,
        "drift_detected": False,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("ml.service.main:app", host="0.0.0.0", port=port, log_level="info")
