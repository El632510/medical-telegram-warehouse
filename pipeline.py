"""
pipeline.py

Dagster pipeline orchestrating the full Medical Telegram Warehouse ELT:

  Op 1: scrape_telegram_data      → runs src/scraper.py
  Op 2: load_raw_to_postgres      → reads JSON from data lake → raw.telegram_messages
  Op 3: run_dbt_transformations   → dbt run + dbt test (raw_staging → raw_marts)
  Op 4: run_yolo_enrichment       → runs src/yolo_detect.py + loads CSV to Postgres

Run locally:
    dagster dev -f pipeline.py
Then open http://localhost:3000, find the job "medical_telegram_pipeline",
and click "Materialize All" or "Launch Run".

Schedule: daily at 02:00 UTC (configurable below).
"""

import os
import json
import glob
import logging
import subprocess
import traceback
from datetime import datetime
from pathlib import Path

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

from dagster import (
    op,
    job,
    schedule,
    OpExecutionContext,
    Failure,
    RetryPolicy,
    In,
    Out,
    Nothing,
    get_dagster_logger,
)

load_dotenv()

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _get_pg_conn():
    """Return a raw psycopg2 connection using .env credentials."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5432)),
        dbname=os.getenv("POSTGRES_DB", "medical_warehouse"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
    )


def _run_subprocess(cmd: list[str], context: OpExecutionContext, cwd: str = "."):
    """Run a shell command, stream stdout/stderr to Dagster logs, raise on failure."""
    context.log.info(f"Running: {' '.join(cmd)}")
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        cwd=cwd,
    )
    if result.stdout:
        context.log.info(result.stdout)
    if result.stderr:
        context.log.warning(result.stderr)
    if result.returncode != 0:
        raise Failure(
            description=f"Command failed (exit {result.returncode}): {' '.join(cmd)}",
        )
    return result


# ---------------------------------------------------------------------------
# Op 1 — Scrape Telegram Data
# ---------------------------------------------------------------------------
@op(
    out=Out(Nothing),
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    description="Runs src/scraper.py to pull messages and images from the three medical Telegram channels.",
)
def scrape_telegram_data(context: OpExecutionContext):
    context.log.info("Starting Telegram scrape for CheMed123, lobelia4cosmetics, tikvahpharma")

    python_exe = str(
        Path(os.getenv("VIRTUAL_ENV", ".venv")) / "Scripts" / "python.exe"
        if os.name == "nt"
        else Path(os.getenv("VIRTUAL_ENV", ".venv")) / "bin" / "python"
    )

    _run_subprocess([python_exe, "-m", "src.scraper"], context)

    # Verify output files were created
    today = datetime.now().strftime("%Y-%m-%d")
    json_files = glob.glob(f"data/raw/telegram_messages/{today}/*.json")
    context.log.info(f"Scraped {len(json_files)} JSON file(s) for {today}: {json_files}")

    if not json_files:
        context.log.warning(
            f"No JSON files found for {today}. "
            "Channels may have no new messages, or scraper ran for a previous date."
        )


# ---------------------------------------------------------------------------
# Op 2 — Load Raw Data to PostgreSQL
# ---------------------------------------------------------------------------
@op(
    ins={"scrape_done": In(Nothing)},
    out=Out(Nothing),
    description="Reads all JSON files from data/raw/telegram_messages/ and upserts them into raw.telegram_messages.",
)
def load_raw_to_postgres(context: OpExecutionContext):
    json_pattern = "data/raw/telegram_messages/**/*.json"
    json_files = glob.glob(json_pattern, recursive=True)

    if not json_files:
        raise Failure("No JSON files found in data lake. Did scrape_telegram_data succeed?")

    context.log.info(f"Found {len(json_files)} JSON file(s) to load.")

    conn = _get_pg_conn()
    cur = conn.cursor()

    # Ensure raw schema and table exist
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.telegram_messages (
            message_id   BIGINT,
            channel_name TEXT,
            message_date TIMESTAMPTZ,
            message_text TEXT,
            has_media    BOOLEAN,
            image_path   TEXT,
            views        INTEGER,
            forwards     INTEGER,
            scraped_at   TIMESTAMPTZ DEFAULT NOW(),
            PRIMARY KEY (message_id, channel_name)
        );
        """
    )
    conn.commit()

    total_upserted = 0
    for filepath in json_files:
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                records = json.load(f)

            if not isinstance(records, list):
                records = [records]

            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO raw.telegram_messages
                    (message_id, channel_name, message_date, message_text,
                     has_media, image_path, views, forwards)
                VALUES %s
                ON CONFLICT (message_id, channel_name) DO UPDATE SET
                    message_text = EXCLUDED.message_text,
                    views        = EXCLUDED.views,
                    forwards     = EXCLUDED.forwards,
                    scraped_at   = NOW()
                """,
                [
                    (
                        r.get("message_id"),
                        r.get("channel_name"),
                        r.get("message_date"),
                        r.get("message_text"),
                        r.get("has_media", False),
                        r.get("image_path"),
                        r.get("views", 0),
                        r.get("forwards", 0),
                    )
                    for r in records
                    if r.get("message_id") and r.get("channel_name")
                ],
            )
            conn.commit()
            total_upserted += len(records)
            context.log.info(f"Loaded {len(records)} records from {filepath}")

        except Exception as e:
            context.log.error(f"Failed to load {filepath}: {e}\n{traceback.format_exc()}")
            conn.rollback()

    cur.close()
    conn.close()
    context.log.info(f"Load complete — {total_upserted} records processed across {len(json_files)} file(s).")


# ---------------------------------------------------------------------------
# Op 3 — Run dbt Transformations
# ---------------------------------------------------------------------------
@op(
    ins={"load_done": In(Nothing)},
    out=Out(Nothing),
    description="Runs `dbt run` then `dbt test` inside the medical_warehouse dbt project.",
)
def run_dbt_transformations(context: OpExecutionContext):
    dbt_project_dir = "medical_warehouse"

    if not Path(dbt_project_dir).exists():
        raise Failure(f"dbt project directory '{dbt_project_dir}' not found.")

    # Resolve dbt executable from the virtual environment
    venv = os.getenv("VIRTUAL_ENV", ".venv")
    if os.name == "nt":
        dbt_exe = str(Path(venv) / "Scripts" / "dbt.exe")
    else:
        dbt_exe = str(Path(venv) / "bin" / "dbt")

    if not Path(dbt_exe).exists():
        dbt_exe = "dbt"  # fall back to PATH

    # dbt run
    context.log.info("Running: dbt run")
    _run_subprocess([dbt_exe, "run", "--profiles-dir", "."], context, cwd=dbt_project_dir)

    # dbt test
    context.log.info("Running: dbt test")
    result = subprocess.run(
        [dbt_exe, "test", "--profiles-dir", "."],
        capture_output=True,
        text=True,
        cwd=dbt_project_dir,
    )
    if result.stdout:
        context.log.info(result.stdout)
    if result.stderr:
        context.log.warning(result.stderr)

    if result.returncode != 0:
        # Log failures but don't stop the pipeline — YOLO enrichment
        # can still run on existing data even if some dbt tests fail.
        context.log.warning(
            "dbt test reported failures. Check dbt logs for details. "
            "Pipeline will continue to YOLO enrichment."
        )
    else:
        context.log.info("dbt run + test completed successfully.")


# ---------------------------------------------------------------------------
# Op 4 — YOLO Enrichment
# ---------------------------------------------------------------------------
@op(
    ins={"dbt_done": In(Nothing)},
    out=Out(Nothing),
    description="Runs src/yolo_detect.py on downloaded images, then loads detection CSV into raw_marts.fct_image_detections.",
)
def run_yolo_enrichment(context: OpExecutionContext):
    venv = os.getenv("VIRTUAL_ENV", ".venv")
    python_exe = (
        str(Path(venv) / "Scripts" / "python.exe")
        if os.name == "nt"
        else str(Path(venv) / "bin" / "python")
    )

    # Run YOLO detection script
    context.log.info("Starting YOLOv8 object detection on downloaded images...")
    _run_subprocess([python_exe, "-m", "src.yolo_detect"], context)

    # Find the output CSV
    csv_candidates = [
        "data/yolo_detections.csv",
        "data/raw/yolo_detections.csv",
        "data/detections.csv",
    ]
    csv_path = next((p for p in csv_candidates if Path(p).exists()), None)

    if not csv_path:
        context.log.warning(
            "YOLO CSV not found at expected paths. "
            "Check src/yolo_detect.py output path. Skipping DB load."
        )
        return

    import csv

    conn = _get_pg_conn()
    cur = conn.cursor()

    # Ensure the detections table exists (mirrors fct_image_detections in raw_marts)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.yolo_detections_staging (
            message_id       BIGINT,
            channel_name     TEXT,
            detection_index  INTEGER,
            detected_class   TEXT,
            confidence_score FLOAT,
            image_category   TEXT,
            loaded_at        TIMESTAMPTZ DEFAULT NOW(),
            PRIMARY KEY (message_id, channel_name, detection_index)
        );
        """
    )
    conn.commit()

    rows_loaded = 0
    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        batch = []
        for row in reader:
            batch.append((
                int(row.get("message_id", 0)),
                row.get("channel_name", ""),
                int(row.get("detection_index", 0)),
                row.get("detected_class", ""),
                float(row.get("confidence_score", 0.0)),
                row.get("image_category", "other"),
            ))

        if batch:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO raw.yolo_detections_staging
                    (message_id, channel_name, detection_index,
                     detected_class, confidence_score, image_category)
                VALUES %s
                ON CONFLICT (message_id, channel_name, detection_index)
                DO UPDATE SET
                    detected_class   = EXCLUDED.detected_class,
                    confidence_score = EXCLUDED.confidence_score,
                    image_category   = EXCLUDED.image_category,
                    loaded_at        = NOW()
                """,
                batch,
            )
            conn.commit()
            rows_loaded = len(batch)

    cur.close()
    conn.close()
    context.log.info(f"YOLO enrichment complete — {rows_loaded} detection rows loaded from {csv_path}.")


# ---------------------------------------------------------------------------
# Job — wire ops into the pipeline DAG
# ---------------------------------------------------------------------------
@job(
    name="medical_telegram_pipeline",
    description=(
        "End-to-end ELT pipeline: "
        "Scrape Telegram → Load raw → dbt transform → YOLO enrich"
    ),
)
def medical_telegram_pipeline():
    scrape_done = scrape_telegram_data()
    load_done   = load_raw_to_postgres(scrape_done=scrape_done)
    dbt_done    = run_dbt_transformations(load_done=load_done)
    run_yolo_enrichment(dbt_done=dbt_done)


# ---------------------------------------------------------------------------
# Schedule — run daily at 02:00 UTC
# ---------------------------------------------------------------------------
@schedule(
    cron_schedule="0 2 * * *",
    job=medical_telegram_pipeline,
    execution_timezone="UTC",
)
def daily_pipeline_schedule(_context):
    """
    Triggers the full ELT pipeline every day at 02:00 UTC.
    In the Dagster UI: go to Automation → Schedules → Toggle ON to activate.
    """
    return {}
