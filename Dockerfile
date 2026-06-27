# =============================================================================
# Dockerfile — medical-telegram-warehouse
# Base: Python 3.11-slim (Debian-based, small footprint)
#
# Covers all five pipeline tasks:
#   Task 1 — Telethon scraper
#   Task 2 — dbt-postgres transformer
#   Task 3 — YOLOv8 object detection (ultralytics)
#   Task 4 — FastAPI analytical API (uvicorn)
#   Task 5 — Dagster orchestration
#
# Secrets are NEVER baked in. Supply them at runtime via docker-compose
# env_file or `docker run --env-file .env`.
# =============================================================================

FROM python:3.11-slim

# ── System-level dependencies ──────────────────────────────────────────────
# libpq-dev  : required to compile psycopg2 (PostgreSQL adapter for dbt/SQLAlchemy)
# gcc / g++  : required to build native Python extensions
# libgl1     : OpenCV runtime dep (used internally by ultralytics/YOLOv8)
# libglib2.0 : additional OpenCV runtime dependency
# curl       : health-check scripts and debugging
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev \
    gcc \
    g++ \
    libgl1 \
    libglib2.0-0 \
    curl \
 && rm -rf /var/lib/apt/lists/*

# ── Working directory ──────────────────────────────────────────────────────
WORKDIR /app

# ── Python dependencies ────────────────────────────────────────────────────
# Copy requirements first to exploit Docker layer caching:
# unchanged requirements → no reinstall on code-only changes.
COPY requirements.txt .
RUN pip install --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt

# ── Copy project source ────────────────────────────────────────────────────
COPY . .

# ── Non-secret runtime environment variables ───────────────────────────────
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DBT_PROFILES_DIR=/app/medical_warehouse

# ── Create runtime directories the pipeline writes to ─────────────────────
RUN mkdir -p data/raw/telegram_messages \
             data/raw/images \
             data/processed \
             logs

# ── Default command — start the FastAPI analytical API ────────────────────
# Override per-service in docker-compose.yml (scraper, dbt, yolo, dagster).
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]
