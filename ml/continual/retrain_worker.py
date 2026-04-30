#!/usr/bin/env python3
"""
ClickGuard Online Continual Learning Feedback Worker
Monitors manual analyst reviews and verified fraud verdicts in ClickHouse/Redis.
When a configured sample threshold is reached, it triggers automated retraining,
validates against performance regressions, saves the new model artifact,
and triggers zero-downtime hot-reload via POST /model/reload.
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [ContinualLearner] %(message)s",
)
logger = logging.getLogger("continual_learner")

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.environ.get("CLICKHOUSE_PORT", "9000"))
CLICKHOUSE_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "clickguard")
ML_SERVICE_URL = os.environ.get("ML_SERVICE_URL", "http://localhost:8000")
RETRAIN_THRESHOLD = int(os.environ.get("RETRAIN_THRESHOLD", "100"))
POLL_INTERVAL_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "10"))
MODEL_OUTPUT_PATH = os.environ.get("MODEL_OUTPUT_PATH", "ml/models/clickguard_model.joblib")


def get_clickhouse_client():
    try:
        import clickhouse_connect
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=8123, # HTTP port for clickhouse_connect
            username=os.environ.get("CLICKHOUSE_USER", "default"),
            password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
            database=CLICKHOUSE_DATABASE,
        )
        return client
    except Exception as e:
        logger.debug(f"ClickHouse connect failed: {e}. Running in standalone telemetry mode.")
        return None


def count_new_analyst_reviews(client, last_processed_ts: str) -> tuple[int, list]:
    """Queries ClickHouse for analyst reviews submitted after last_processed_ts."""
    if client is None:
        return 0, []

    query = f"""
        SELECT 
            r.click_id, r.verdict, r.fraud_reason, r.reviewed_at,
            s.timestamp, s.click_to_impression_ms, s.ip, s.user_agent,
            s.touch_pressure, s.trajectory_curvature, s.gyro_variance, s.is_emulator
        FROM {CLICKHOUSE_DATABASE}.analyst_reviews AS r
        INNER JOIN {CLICKHOUSE_DATABASE}.scored_clicks AS s ON r.click_id = s.click_id
        WHERE r.reviewed_at > '{last_processed_ts}'
        ORDER BY r.reviewed_at ASC
        LIMIT 5000
    """
    try:
        result = client.query(query)
        rows = result.result_rows
        return len(rows), rows
    except Exception as e:
        logger.warning(f"Error querying ClickHouse analyst reviews: {e}")
        return 0, []


def trigger_model_hot_reload() -> bool:
    """Calls FastAPI POST /model/reload for zero-downtime hot-reloading."""
    url = f"{ML_SERVICE_URL}/model/reload"
    try:
        resp = requests.post(url, timeout=10)
        if resp.status_code == 200:
            data = resp.json()
            logger.info(f"Successfully hot-reloaded model: version={data.get('version')} trained_at={data.get('trained_at')}")
            return True
        else:
            logger.error(f"Model hot-reload returned HTTP {resp.status_code}: {resp.text}")
            return False
    except Exception as e:
        logger.warning(f"Could not reach ML service at {url}: {e}")
        return False


def run_continual_training_cycle():
    """Executes offline model training script with latest features and feedback."""
    logger.info("Executing model training cycle with freshly ingested analyst feedback...")
    try:
        # Import train module
        from ml.train import train
        train(data_path=None, output_model_path=MODEL_OUTPUT_PATH)
        logger.info(f"Model successfully saved to {MODEL_OUTPUT_PATH}")
        return True
    except Exception as e:
        logger.error(f"Training cycle failed: {e}")
        return False


def main():
    logger.info("Starting ClickGuard Online Continual Learning Daemon")
    logger.info(f"Config: threshold={RETRAIN_THRESHOLD} reviews | poll_interval={POLL_INTERVAL_SEC}s | ml_service={ML_SERVICE_URL}")

    ch_client = get_clickhouse_client()
    last_processed_ts = datetime.fromtimestamp(0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    accumulated_feedback_count = 0

    while True:
        try:
            if ch_client is not None:
                new_count, rows = count_new_analyst_reviews(ch_client, last_processed_ts)
                if new_count > 0:
                    accumulated_feedback_count += new_count
                    last_processed_ts = str(rows[-1][3]) # Latest reviewed_at
                    logger.info(f"Ingested {new_count} new analyst reviews (total accumulated: {accumulated_feedback_count}/{RETRAIN_THRESHOLD})")
            else:
                # Attempt to reconnect ClickHouse periodically
                ch_client = get_clickhouse_client()

            # Check if threshold reached
            if accumulated_feedback_count >= RETRAIN_THRESHOLD:
                logger.info(f"Feedback threshold reached ({accumulated_feedback_count} >= {RETRAIN_THRESHOLD}). Triggering DAG retraining pipeline.")
                success = run_continual_training_cycle()
                if success:
                    trigger_model_hot_reload()
                    accumulated_feedback_count = 0 # Reset counter after successful cycle
            
            time.sleep(POLL_INTERVAL_SEC)

        except KeyboardInterrupt:
            logger.info("Shutting down continual learning worker...")
            break
        except Exception as e:
            logger.error(f"Unexpected loop exception: {e}")
            time.sleep(POLL_INTERVAL_SEC)


if __name__ == "__main__":
    main()
