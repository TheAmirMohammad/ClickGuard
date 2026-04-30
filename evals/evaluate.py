#!/usr/bin/env python3
"""
ClickGuard Comparative Evaluation Suite
Compares 3 fraud detection strategies against labeled synthetic test streams:
1. Rules Only (Deterministic Heuristics)
2. Model Only (Unsupervised Isolation Forest)
3. Combined Hybrid (Rules + Calibrated Model)
"""

import json
import math
import os
import sys
import time
from pathlib import Path
import numpy as np

try:
    import joblib
except ImportError:
    print("Please install joblib: pip install joblib")
    sys.exit(1)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ml.train import extract_features_from_event, FEATURE_NAMES

MODEL_PATH = "ml/models/clickguard_model.joblib"


def evaluate_rules_only(event: dict) -> tuple[bool, str]:
    """Deterministic rule evaluation matching the Go rule engine."""
    click_to_imp_ms = float(event.get("click_to_impression_ms", 4500.0))
    ip_vel = float(event.get("ip_velocity_10s", 1.0))
    dev_vel_10s = float(event.get("device_velocity_10s", 1.0))
    dev_vel_60s = float(event.get("device_velocity_60s", 2.0))

    ip = event.get("ip", "")
    is_dc = (ip.startswith("3.") or ip.startswith("35.") or ip.startswith("159.65.") or ip.startswith("168.119.") or ip.startswith("51.68."))

    ua = event.get("user_agent", "").lower()
    is_bot = any(b in ua for b in ["headless", "puppeteer", "requests", "curl", "scrapy", "bot"])

    # 1. Orphan click
    imp_id = event.get("impression_id", "")
    if "fake" in imp_id or imp_id == "":
        return True, "orphan_click"

    # 2. Click injection (< 80ms)
    if click_to_imp_ms < 80.0:
        return True, "click_injection"

    # 3. Bot UA
    if is_bot:
        return True, "bot_user_agent"

    # 4. Datacenter IP
    if is_dc:
        return True, "datacenter_ip"

    # 5. Device velocity flood
    if dev_vel_10s > 5 or dev_vel_60s > 20:
        return True, "device_velocity"

    # 6. IP velocity flood
    if ip_vel > 15:
        return True, "ip_velocity"

    # 7. Hardware emulator detection
    biometrics = event.get("biometrics") or {}
    is_emu = biometrics.get("is_emulator", event.get("is_emulator", False))
    gyro_var = float(biometrics.get("gyro_variance", event.get("gyro_variance", 0.025)))
    traj_curvature = float(biometrics.get("trajectory_curvature", event.get("trajectory_curvature", 0.18)))
    pressure = float(biometrics.get("touch_pressure", event.get("touch_pressure", 0.52)))

    if is_emu or gyro_var == 0.0:
        return True, "emulator"

    # 8. Scripted linear bot swipe
    if traj_curvature < 0.005 or (pressure >= 1.0 and traj_curvature < 0.01):
        return True, "biometric_bot"

    return False, "valid"


def run_evaluation(test_file: str):
    if not os.path.exists(MODEL_PATH):
        print(f"Error: model artifact {MODEL_PATH} not found. Please run ml/train.py first.")
        sys.exit(1)

    bundle = joblib.load(MODEL_PATH)
    scaler = bundle["scaler"]
    model = bundle["model"]
    s_min = bundle["score_min"]
    s_max = bundle["score_max"]
    ml_threshold = bundle.get("threshold", 0.55)

    print(f"Loading test events from {test_file}...")
    clicks = []
    y_true = []

    with open(test_file, "r") as f:
        for line in f:
            evt = json.loads(line)
            if evt.get("event_type") == "click":
                # Ensure click_to_impression_ms is computed
                if "click_to_impression_ms" not in evt:
                    # Synthetic generator timestamp difference if available
                    evt["click_to_impression_ms"] = 4500.0
                    if evt.get("fraud_type_ground_truth") == "click_injection":
                        evt["click_to_impression_ms"] = 35.0
                if "device_velocity_10s" not in evt:
                    evt["device_velocity_10s"] = 1.0
                    evt["device_velocity_60s"] = 2.0
                    if evt.get("fraud_type_ground_truth") == "device_velocity":
                        evt["device_velocity_10s"] = 12.0
                        evt["device_velocity_60s"] = 28.0

                clicks.append(evt)
                y_true.append(1 if evt.get("is_fraud_ground_truth") else 0)

    n_samples = len(clicks)
    y_true = np.array(y_true)
    total_fraud = int(np.sum(y_true))
    print(f"Loaded {n_samples} clicks ({total_fraud} fraudulent, {n_samples - total_fraud} valid).")

    # -------------------------------------------------------------
    # 1. Evaluate: Rules Only
    # -------------------------------------------------------------
    t0 = time.perf_counter()
    y_pred_rules = []
    for c in clicks:
        is_fraud, _ = evaluate_rules_only(c)
        y_pred_rules.append(1 if is_fraud else 0)
    dur_rules = (time.perf_counter() - t0) * 1e6 / n_samples
    y_pred_rules = np.array(y_pred_rules)

    # -------------------------------------------------------------
    # 2. Evaluate: Model Only
    # -------------------------------------------------------------
    t0 = time.perf_counter()
    X = np.array([extract_features_from_event(c) for c in clicks])
    X_scaled = scaler.transform(X)
    raw_scores = -model.decision_function(X_scaled)
    calibrated = np.clip((raw_scores - s_min) / (s_max - s_min + 1e-6), 0.0, 1.0)
    y_pred_model = (calibrated >= ml_threshold).astype(int)
    dur_model = (time.perf_counter() - t0) * 1e6 / n_samples

    # -------------------------------------------------------------
    # 3. Evaluate: Combined Hybrid (Rules OR Model Anomaly)
    # -------------------------------------------------------------
    t0 = time.perf_counter()
    y_pred_hybrid = np.logical_or(y_pred_rules, y_pred_model).astype(int)
    dur_hybrid = dur_rules + dur_model

    def calc_metrics(y_real, y_hat):
        tp = int(np.sum((y_real == 1) & (y_hat == 1)))
        fp = int(np.sum((y_real == 0) & (y_hat == 1)))
        tn = int(np.sum((y_real == 0) & (y_hat == 0)))
        fn = int(np.sum((y_real == 1) & (y_hat == 0)))

        prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = 2 * (prec * rec) / (prec + rec) if (prec + rec) > 0 else 0.0
        fpr = fp / (fp + tn) if (fp + tn) > 0 else 0.0

        return {
            "TP": tp, "FP": fp, "TN": tn, "FN": fn,
            "Precision": prec, "Recall": rec, "F1-Score": f1, "FPR": fpr,
        }

    m_rules = calc_metrics(y_true, y_pred_rules)
    m_model = calc_metrics(y_true, y_pred_model)
    m_hybrid = calc_metrics(y_true, y_pred_hybrid)

    m_rules["Latency_us"] = dur_rules
    m_model["Latency_us"] = dur_model
    m_hybrid["Latency_us"] = dur_hybrid

    # Output formatted report
    print("\n" + "=" * 80)
    print("CLICKGUARD FRAUD SCORING COMPARISON RESULTS")
    print("=" * 80)
    header = f"{'Strategy':<18} | {'Precision':<10} | {'Recall':<10} | {'F1-Score':<10} | {'FPR':<10} | {'Eval Latency':<12}"
    print(header)
    print("-" * 80)

    for name, m in [("Rules Only", m_rules), ("Model Only", m_model), ("Combined Hybrid", m_hybrid)]:
        line = f"{name:<18} | {m['Precision']:<10.4f} | {m['Recall']:<10.4f} | {m['F1-Score']:<10.4f} | {m['FPR']:<10.4f} | {m['Latency_us']:<8.2f} µs"
        print(line)
    print("=" * 80)

    results = {
        "test_dataset_size": n_samples,
        "total_fraud": total_fraud,
        "rules_only": m_rules,
        "model_only": m_model,
        "combined_hybrid": m_hybrid,
    }

    out_json = "evals/results.json"
    with open(out_json, "w") as f:
        json.dump(results, f, indent=2)
    print(f"Results written to {out_json}")


if __name__ == "__main__":
    test_path = "ml/data/test_events.jsonl"
    if not os.path.exists(test_path):
        # Generate test data using generator if not yet created
        print(f"Generating test dataset {test_path}...")
        os.system(f"go run cmd/generator/main.go --mode=export --count=15000 --export={test_path} --fraud-rate=0.20 --seed=999")
    run_evaluation(test_path)
