"""
src/load_detections.py
=======================
Task 3 — Load YOLO Detection Results to PostgreSQL
10 Academy | Week 8 | Kara Solutions — medical-telegram-warehouse

PURPOSE
-------
Reads data/processed/yolo_detections.csv (produced by src/yolo_detect.py)
and upserts all rows into raw.image_detections.

This mirrors the same Extract → Load pattern used by load_to_postgres.py
in Task 2: CSV is the "raw" artifact, this script is the "Load" step,
and the dbt model fct_image_detections.sql is the "Transform" step.

USAGE
-----
  python src/load_detections.py

ENVIRONMENT VARIABLES (from .env — same as Task 2)
----------------------------------------------------
  POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD
"""

import csv
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import execute_values

# ─────────────────────────────────────────────────────────────────────────────
# 0.  BOOTSTRAP
# ─────────────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "localhost"),
    "port":     int(os.getenv("POSTGRES_PORT", 5432)),
    "dbname":   os.getenv("POSTGRES_DB", "medical_warehouse"),
    "user":     os.getenv("POSTGRES_USER", "warehouse_user"),
    "password": os.getenv("POSTGRES_PASSWORD", ""),
}

CSV_PATH = PROJECT_ROOT / "data" / "processed" / "yolo_detections.csv"
LOGS_DIR = PROJECT_ROOT / "logs"

# ─────────────────────────────────────────────────────────────────────────────
# 1.  LOGGING
# ─────────────────────────────────────────────────────────────────────────────
def setup_logging() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOGS_DIR / f"load_detections_{datetime.now().strftime('%Y-%m-%d')}.log"
    fmt = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    logger = logging.getLogger("load_detections")
    logger.setLevel(logging.DEBUG)
    if logger.handlers:
        return logger
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(logging.Formatter(fmt))
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter(fmt))
    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger

logger = setup_logging()

# ─────────────────────────────────────────────────────────────────────────────
# 2.  DDL
# ─────────────────────────────────────────────────────────────────────────────
DDL_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw.image_detections (
    id                 SERIAL PRIMARY KEY,
    message_id         BIGINT          NOT NULL,
    channel_name       TEXT            NOT NULL,
    image_path         TEXT,
    detection_index    INTEGER         NOT NULL,    -- disambiguates multiple
                                                      -- instances of the same
                                                      -- class in one image
                                                      -- (e.g. two bottles = idx 1, 2)
    detected_class     TEXT,                       -- NULL when no objects detected
    confidence_score   NUMERIC(5,4),                -- NULL when no objects detected
    image_category     TEXT            NOT NULL,    -- promotional|product_display|lifestyle|other
    processed_at       TIMESTAMPTZ,
    loaded_at          TIMESTAMPTZ     DEFAULT NOW(),

    -- detection_index is REQUIRED in this key: YOLO can detect the same
    -- class multiple times in one image (e.g. two bottles), which would
    -- otherwise collide on (message_id, channel_name, detected_class,
    -- image_path) and cause "ON CONFLICT DO UPDATE command cannot affect
    -- row a second time" (CardinalityViolation) during batch upsert.
    UNIQUE (message_id, channel_name, image_path, detection_index)
);
"""

DDL_COMMENT = """
COMMENT ON TABLE raw.image_detections IS
    'YOLOv8 object detection results from src/yolo_detect.py.
     One row per detected object per image. Loaded by src/load_detections.py.
     Transformed by models/marts/fct_image_detections.sql.';
"""

# ─────────────────────────────────────────────────────────────────────────────
# 3.  LOAD LOGIC
# ─────────────────────────────────────────────────────────────────────────────
UPSERT_SQL = """
INSERT INTO raw.image_detections (
    message_id, channel_name, image_path, detection_index, detected_class,
    confidence_score, image_category, processed_at, loaded_at
)
VALUES %s
ON CONFLICT (message_id, channel_name, image_path, detection_index) DO UPDATE SET
    detected_class    = EXCLUDED.detected_class,
    confidence_score  = EXCLUDED.confidence_score,
    image_category    = EXCLUDED.image_category,
    processed_at       = EXCLUDED.processed_at,
    loaded_at           = NOW();
"""


def get_connection():
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        logger.debug("Connected to PostgreSQL: %s/%s", DB_CONFIG["host"], DB_CONFIG["dbname"])
        return conn
    except psycopg2.OperationalError as exc:
        logger.error("Cannot connect to PostgreSQL: %s", exc)
        raise


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL_CREATE_TABLE)
        cur.execute(DDL_COMMENT)
    conn.commit()
    logger.info("Schema ready: raw.image_detections")


def load_csv_rows() -> list[tuple]:
    if not CSV_PATH.exists():
        logger.error(
            "CSV not found: %s\nRun src/yolo_detect.py first.", CSV_PATH
        )
        return []

    rows = []
    loaded_at = datetime.now(timezone.utc).isoformat()

    with open(CSV_PATH, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for r in reader:
            confidence = r["confidence_score"]
            rows.append((
                int(r["message_id"]),
                r["channel_name"],
                r["image_path"] or None,
                int(r["detection_index"]),
                r["detected_class"] or None,
                float(confidence) if confidence else None,
                r["image_category"],
                r["processed_at"] or None,
                loaded_at,
            ))

    # Defensive dedup: collapse any rows sharing the same conflict key,
    # keeping the LAST occurrence (most recent CSV write wins). This
    # protects against CardinalityViolation even if a stale or manually
    # edited CSV contains accidental duplicate keys.
    deduped = {}
    for row in rows:
        key = (row[0], row[1], row[2], row[3])  # message_id, channel_name, image_path, detection_index
        deduped[key] = row

    if len(deduped) < len(rows):
        logger.warning(
            "Removed %d duplicate row(s) sharing the same conflict key before loading",
            len(rows) - len(deduped),
        )

    final_rows = list(deduped.values())
    logger.info("Loaded %d rows from %s (%d unique after dedup)", len(rows), CSV_PATH.name, len(final_rows))
    return final_rows


def upsert_rows(conn, rows: list[tuple], batch_size: int = 500) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        for i in range(0, len(rows), batch_size):
            batch = rows[i : i + batch_size]
            execute_values(cur, UPSERT_SQL, batch)
    conn.commit()
    return len(rows)


# ─────────────────────────────────────────────────────────────────────────────
# 4.  MAIN
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("medical-telegram-warehouse | Task 3 Detection Loader")
    logger.info("Run started: %s UTC", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    logger.info("=" * 60)

    conn = get_connection()
    try:
        ensure_schema(conn)
        rows = load_csv_rows()

        if not rows:
            logger.warning("No rows to load. Exiting.")
            sys.exit(0)

        count = upsert_rows(conn, rows)
        logger.info("=" * 60)
        logger.info("LOAD COMPLETE — %d rows upserted into raw.image_detections", count)
        logger.info("Next step: cd medical_warehouse && dbt run --select fct_image_detections")
        logger.info("=" * 60)
    finally:
        conn.close()
