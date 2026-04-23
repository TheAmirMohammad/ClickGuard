FROM python:3.11-slim

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY ml/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY ml /app/ml
COPY internal/domain /app/internal/domain

# Pre-train baseline model artifact if missing
RUN python /app/ml/train.py

EXPOSE 8000

ENV MODEL_PATH=/app/ml/models/clickguard_model.joblib
ENV PORT=8000

CMD ["uvicorn", "ml.service.main:app", "--host", "0.0.0.0", "--port", "8000"]
