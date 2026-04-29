#!/usr/bin/env python3
"""
ClickGuard Offline Model Training Pipeline
Trains an Isolation Forest anomaly detector on synthesized ad-click features,
computes calibration curves, evaluates performance metrics, and tracks feature drift baselines.
"""

import json
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np

try:
    import joblib
    from sklearn.ensemble import IsolationForest
    from sklearn.metrics import precision_recall_fscore_support, roc_auc_score
    from sklearn.preprocessing import StandardScaler
except ImportError as e:
    print(f"Error importing scikit-learn or dependencies: {e}")
    print("Please install requirements: pip install -r ml/requirements.txt")
    sys.exit(1)

FEATURE_NAMES = [
    "click_to_impression_ms",
    "ip_velocity_10s",
    "device_velocity_10s",
    "device_velocity_60s",
    "is_datacenter_ip",
    "is_bot_ua",
    "hour_sin",
    "hour_cos",
    "touch_pressure",
    "trajectory_curvature",
    "gyro_variance",
    "is_emulator",
]


def extract_features_from_event(event: dict) -> np.ndarray:
    """Extract numeric feature array from a single event dictionary."""
    ts_str = event.get("timestamp", "")
    try:
        dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        hour = dt.hour
    except Exception:
        hour = 12

    hour_sin = math.sin(2 * math.pi * hour / 24.0)
    hour_cos = math.cos(2 * math.pi * hour / 24.0)

    # In synthetic event data, these may be provided or derived
    click_to_imp_ms = float(event.get("click_to_impression_ms", 4500.0))
    ip_vel = float(event.get("ip_velocity_10s", 1.0))
    dev_vel_10s = float(event.get("device_velocity_10s", 1.0))
    dev_vel_60s = float(event.get("device_velocity_60s", 2.0))

    ip = event.get("ip", "")
    is_dc = 1.0 if (ip.startswith("3.") or ip.startswith("35.") or ip.startswith("159.65.") or ip.startswith("168.119.") or ip.startswith("51.68.")) else 0.0

    ua = event.get("user_agent", "").lower()
    is_bot = 1.0 if any(b in ua for b in ["headless", "puppeteer", "requests", "curl", "scrapy", "bot"]) else 0.0

    # Behavioral biometrics extraction
    biometrics = event.get("biometrics") or {}
    touch_pressure = float(biometrics.get("touch_pressure", event.get("touch_pressure", 0.52)))
    traj_curvature = float(biometrics.get("trajectory_curvature", event.get("trajectory_curvature", 0.18)))
    gyro_var = float(biometrics.get("gyro_variance", event.get("gyro_variance", 0.025)))
    is_emu = 1.0 if (biometrics.get("is_emulator", event.get("is_emulator", False))) else 0.0

    return np.array([
        click_to_imp_ms,
        ip_vel,
        dev_vel_10s,
        dev_vel_60s,
        is_dc,
        is_bot,
        hour_sin,
        hour_cos,
        touch_pressure,
        traj_curvature,
        gyro_var,
        is_emu,
    ], dtype=np.float32)


def generate_synthetic_features(n_samples: int = 25000, fraud_rate: float = 0.18, seed: int = 42):
    """Generates synthetic features and ground-truth labels for offline training."""
    rng = np.random.default_rng(seed)
    n_fraud = int(n_samples * fraud_rate)
    n_valid = n_samples - n_fraud

    # 1. Valid clicks: human reaction delay, low velocity, natural biomechanics
    valid_delay = rng.lognormal(mean=8.4, sigma=0.6, size=n_valid) # ~4000ms
    valid_delay = np.clip(valid_delay, 1200, 35000)
    valid_ip_vel = rng.poisson(lam=1.1, size=n_valid) + 1
    valid_dev_10s = rng.poisson(lam=1.05, size=n_valid) + 1
    valid_dev_60s = valid_dev_10s + rng.poisson(lam=1.2, size=n_valid)
    valid_dc = np.zeros(n_valid)
    valid_bot = np.zeros(n_valid)
    valid_hours = rng.integers(0, 24, size=n_valid)

    # Valid biometrics: thumb curvature (0.08 - 0.28), tremor variance (0.012 - 0.040), normal pressure
    valid_pressure = np.clip(rng.normal(loc=0.52, scale=0.09, size=n_valid), 0.25, 0.85)
    valid_curvature = rng.uniform(0.08, 0.28, size=n_valid)
    valid_gyro = rng.uniform(0.012, 0.040, size=n_valid)
    valid_emu = np.zeros(n_valid)

    # 2. Fraud clicks: multi-pattern mixtures including emulator farms and linear touch swarms
    patterns = rng.integers(0, 6, size=n_fraud)
    fraud_delay = np.zeros(n_fraud)
    fraud_ip_vel = np.zeros(n_fraud)
    fraud_dev_10s = np.zeros(n_fraud)
    fraud_dev_60s = np.zeros(n_fraud)
    fraud_dc = np.zeros(n_fraud)
    fraud_bot = np.zeros(n_fraud)
    fraud_hours = rng.integers(0, 24, size=n_fraud)
    fraud_pressure = np.zeros(n_fraud)
    fraud_curvature = np.zeros(n_fraud)
    fraud_gyro = np.zeros(n_fraud)
    fraud_emu = np.zeros(n_fraud)

    for i in range(n_fraud):
        p = patterns[i]
        if p == 0:
            # Click injection: impossible fast clicks (< 70ms)
            fraud_delay[i] = rng.uniform(15, 65)
            fraud_ip_vel[i] = rng.integers(1, 3)
            fraud_dev_10s[i] = 1
            fraud_dev_60s[i] = 1
            fraud_pressure[i] = 0.8
            fraud_curvature[i] = 0.001
            fraud_gyro[i] = 0.002
        elif p == 1:
            # Device/IP click flood
            fraud_delay[i] = rng.uniform(100, 300)
            fraud_ip_vel[i] = rng.integers(16, 45)
            fraud_dev_10s[i] = rng.integers(8, 25)
            fraud_dev_60s[i] = rng.integers(25, 70)
            fraud_pressure[i] = 0.9
            fraud_curvature[i] = 0.005
            fraud_gyro[i] = 0.001
        elif p == 2:
            # Datacenter crawler
            fraud_delay[i] = rng.uniform(1500, 4000)
            fraud_ip_vel[i] = rng.integers(2, 6)
            fraud_dev_10s[i] = 1
            fraud_dev_60s[i] = 2
            fraud_dc[i] = 1.0
            fraud_pressure[i] = 0.5
            fraud_curvature[i] = 0.04
            fraud_gyro[i] = 0.004
        elif p == 3:
            # Bot UA scraper
            fraud_delay[i] = rng.uniform(1000, 2500)
            fraud_ip_vel[i] = rng.integers(3, 8)
            fraud_dev_10s[i] = 2
            fraud_dev_60s[i] = 4
            fraud_bot[i] = 1.0
            fraud_pressure[i] = 1.0
            fraud_curvature[i] = 0.0
            fraud_gyro[i] = 0.0
        elif p == 4:
            # Android Emulator Farm: zero gyroscope tremor
            fraud_delay[i] = rng.uniform(1100, 3200)
            fraud_ip_vel[i] = rng.integers(1, 4)
            fraud_dev_10s[i] = 1
            fraud_dev_60s[i] = 2
            fraud_pressure[i] = 0.50
            fraud_curvature[i] = 0.02
            fraud_gyro[i] = 0.0 # Absolute zero gyro hardware sensor
            fraud_emu[i] = 1.0
        else:
            # Scripted Bot Swarm: Linear trajectory swipe via adb input
            fraud_delay[i] = rng.uniform(600, 1800)
            fraud_ip_vel[i] = rng.integers(2, 6)
            fraud_dev_10s[i] = 2
            fraud_dev_60s[i] = 3
            fraud_pressure[i] = 1.0 # Exact 1.0 binary pressure
            fraud_curvature[i] = 0.0001 # Mathematically straight coordinate line
            fraud_gyro[i] = 0.0001

    # Combine
    X_delay = np.concatenate([valid_delay, fraud_delay])
    X_ip_vel = np.concatenate([valid_ip_vel, fraud_ip_vel])
    X_dev_10s = np.concatenate([valid_dev_10s, fraud_dev_10s])
    X_dev_60s = np.concatenate([valid_dev_60s, fraud_dev_60s])
    X_dc = np.concatenate([valid_dc, fraud_dc])
    X_bot = np.concatenate([valid_bot, fraud_bot])
    X_hours = np.concatenate([valid_hours, fraud_hours])
    X_pressure = np.concatenate([valid_pressure, fraud_pressure])
    X_curvature = np.concatenate([valid_curvature, fraud_curvature])
    X_gyro = np.concatenate([valid_gyro, fraud_gyro])
    X_emu = np.concatenate([valid_emu, fraud_emu])

    X_sin = np.sin(2 * np.pi * X_hours / 24.0)
    X_cos = np.cos(2 * np.pi * X_hours / 24.0)

    X = np.column_stack([
        X_delay,
        X_ip_vel,
        X_dev_10s,
        X_dev_60s,
        X_dc,
        X_bot,
        X_sin,
        X_cos,
        X_pressure,
        X_curvature,
        X_gyro,
        X_emu,
    ])
    y = np.concatenate([np.zeros(n_valid, dtype=int), np.ones(n_fraud, dtype=int)])

    # Shuffle
    indices = rng.permutation(n_samples)
    return X[indices], y[indices]


def train(data_path: str = None, output_model_path: str = "ml/models/clickguard_model.joblib"):
    print("=" * 60)
    print("ClickGuard Offline Anomaly Detection Model Training")
    print("=" * 60)

    # 1. Prepare Dataset
    if data_path and os.path.exists(data_path):
        print(f"Loading training data from {data_path}...")
        X_list, y_list = [], []
        with open(data_path, "r") as f:
            for line in f:
                event = json.loads(line)
                if event.get("event_type") == "click":
                    feats = extract_features_from_event(event)
                    is_fraud = 1 if event.get("is_fraud_ground_truth") else 0
                    X_list.append(feats)
                    y_list.append(is_fraud)
        X = np.array(X_list)
        y = np.array(y_list)
    else:
        print("Generating 30,000 synthetic training samples...")
        X, y = generate_synthetic_features(n_samples=30000, fraud_rate=0.18, seed=42)

    n_samples, n_features = X.shape
    fraud_count = int(np.sum(y))
    print(f"Dataset size: {n_samples} clicks | Fraud: {fraud_count} ({fraud_count/n_samples*100:.2f}%)")

    # 2. Split Train / Validation
    split_idx = int(n_samples * 0.8)
    X_train, X_val = X[:split_idx], X[split_idx:]
    y_train, y_val = y[:split_idx], y[split_idx:]

    # 3. Fit Scaler & Isolation Forest
    print("Fitting StandardScaler and IsolationForest (n_estimators=100)...")
    scaler = StandardScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    X_val_scaled = scaler.transform(X_val)

    # Train IsolationForest on train split
    iso_forest = IsolationForest(
        n_estimators=100,
        max_samples="auto",
        contamination=0.18,
        random_state=42,
        n_jobs=-1,
    )
    iso_forest.fit(X_train_scaled)

    # 4. Calibration & Evaluation
    # IsolationForest decision_function: lower score = more anomalous
    # We invert and map to [0, 1] probability range via sigmoid
    val_raw_scores = -iso_forest.decision_function(X_val_scaled)
    # Calibrate min/max for sigmoid
    score_min = np.percentile(val_raw_scores, 1)
    score_max = np.percentile(val_raw_scores, 99)
    val_calibrated = np.clip((val_raw_scores - score_min) / (score_max - score_min + 1e-6), 0.0, 1.0)

    # Threshold for binary decision
    threshold = 0.55
    y_pred = (val_calibrated >= threshold).astype(int)

    precision, recall, f1, _ = precision_recall_fscore_support(y_val, y_pred, average="binary", zero_division=0)
    roc_auc = roc_auc_score(y_val, val_calibrated)

    print("\nValidation Performance Metrics:")
    print(f"  - Precision : {precision:.4f}")
    print(f"  - Recall    : {recall:.4f}")
    print(f"  - F1-Score  : {f1:.4f}")
    print(f"  - ROC-AUC   : {roc_auc:.4f}")

    # 5. Calculate Drift Baseline Statistics
    drift_baseline = {}
    for idx, name in enumerate(FEATURE_NAMES):
        col = X[:, idx]
        drift_baseline[name] = {
            "mean": float(np.mean(col)),
            "std": float(np.std(col)),
            "p25": float(np.percentile(col, 25)),
            "p50": float(np.percentile(col, 50)),
            "p75": float(np.percentile(col, 75)),
            "p95": float(np.percentile(col, 95)),
        }

    # 6. Save Model Artifact
    model_dir = Path(output_model_path).parent
    model_dir.mkdir(parents=True, exist_ok=True)

    bundle = {
        "version": "clickguard-isoforest-v1.0.0",
        "model": iso_forest,
        "scaler": scaler,
        "score_min": float(score_min),
        "score_max": float(score_max),
        "threshold": float(threshold),
        "feature_names": FEATURE_NAMES,
        "drift_baseline": drift_baseline,
        "metrics": {
            "precision": float(precision),
            "recall": float(recall),
            "f1_score": float(f1),
            "roc_auc": float(roc_auc),
        },
        "trained_at": datetime.now(timezone.utc).isoformat(),
    }

    joblib.dump(bundle, output_model_path)
    print(f"\nModel artifact successfully saved to: {output_model_path}")
    print("=" * 60)


if __name__ == "__main__":
    train()
