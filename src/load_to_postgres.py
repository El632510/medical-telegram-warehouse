"""
src/load_to_postgres.py
=======================
Task 2 — Load Raw Data to PostgreSQL
10 Academy | Week 8 | Kara Solutions — medical-telegram-warehouse

PURPOSE
-------
Reads every JSON file from the raw data lake and upserts all records into
the PostgreSQL table  raw.telegram_messages.

This is the "Load" step of the ELT pipeline:
    Extract  (scraper.py)  →  Load (this script)  →  Transform (dbt)

The script is IDEMPOTENT — running it multiple times will not create
duplicate rows.  It uses INSERT ... ON CONFLICT DO UPDATE (upsert) keyed
on (message_id, channel_name).

DATA LAKE EXPECTED STRUCTURE
-----------------------------
  data/raw/telegram_messages/
      YYYY-MM-DD/
          CheMed123.json
          lobelia4cosmetics.json
          tikvahpharma.json
          ...

USAGE
-----
  python src/load_to_postgres.py                  # load everything
  python src/load_to_postgres.py --date 2026-06-28  # single date partition
  python src/load_to_postgres.py --channel CheMed123 # single channel

ENVIRONMENT VARIABLES (from .env)
----------------------------------
  POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD
"""

import argparse
import json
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

# ─────────────────────────────────────────────────────────────────────────────
# 1.  CONFIG
# ─────────────────────────────────────────────────────────────────────────────
DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "localhost"),
    "port":     int(os.getenv("POSTGRES_PORT", 5432)),
    "dbname":   os.getenv("POSTGRES_DB", "medical_warehouse"),
    "user":     os.getenv("POSTGRES_USER", "warehouse_user"),
    "password": os.getenv("POSTGRES_PASSWORD", ""),
}

MESSAGES_DIR = PROJECT_ROOT / "data" / "raw" / "telegram_messages"
LOGS_DIR     = PROJECT_ROOT / "logs"

# ─────────────────────────────────────────────────────────────────────────────
# 2.  LOGGING
# ─────────────────────────────────────────────────────────────────────────────
def setup_logging() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOGS_DIR / f"loader_{datetime.now().strftime('%Y-%m-%d')}.log"
    fmt = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    logger = logging.getLogger("loader")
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
# 3.  DDL — create raw schema and table if they do not exist
# ─────────────────────────────────────────────────────────────────────────────
DDL_CREATE_SCHEMA = "CREATE SCHEMA IF NOT EXISTS raw;"

DDL_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw.telegram_messages (
    -- Natural composite key from the Telegram API
    message_id      BIGINT          NOT NULL,
    channel_name    TEXT            NOT NULL,

    -- Core message fields (challenge spec)
    message_date    TIMESTAMPTZ,
    message_text    TEXT,
    has_media       BOOLEAN         DEFAULT FALSE,
    media_type      TEXT,           -- 'photo' | 'document' | 'other' | NULL
    image_path      TEXT,           -- relative path, NULL if no image
    views           INTEGER         DEFAULT 0,
    forwards        INTEGER         DEFAULT 0,

    -- Pipeline metadata
    scraped_at      TIMESTAMPTZ,
    loaded_at       TIMESTAMPTZ     DEFAULT NOW(),

    -- Composite primary key — guarantees upsert idempotency
    PRIMARY KEY (message_id, channel_name)
);
"""

DDL_COMMENT_TABLE = """
COMMENT ON TABLE raw.telegram_messages IS
    'Raw messages scraped from Ethiopian medical Telegram channels.
     Populated by src/load_to_postgres.py. Do not edit manually.
     Transformed by dbt staging/mart models.';
"""

# ─────────────────────────────────────────────────────────────────────────────
# 4.  UPSERT SQL
# ─────────────────────────────────────────────────────────────────────────────
UPSERT_SQL = """
INSERT INTO raw.telegram_messages (
    message_id, channel_name, message_date, message_text,
    has_media, media_type, image_path, views, forwards,
    scraped_at, loaded_at
)
VALUES %s
ON CONFLICT (message_id, channel_name) DO UPDATE SET
    message_date  = EXCLUDED.message_date,
    message_text  = EXCLUDED.message_text,
    has_media     = EXCLUDED.has_media,
    media_type    = EXCLUDED.media_type,
    image_path    = EXCLUDED.image_path,
    views         = EXCLUDED.views,
    forwards      = EXCLUDED.forwards,
    scraped_at    = EXCLUDED.scraped_at,
    loaded_at     = NOW();
"""

# ─────────────────────────────────────────────────────────────────────────────
# 5.  HELPERS
# ─────────────────────────────────────────────────────────────────────────────
def get_connection():
    """Return a psycopg2 connection using DB_CONFIG."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        logger.debug(
            "Connected to PostgreSQL: %s@%s:%s/%s",
            DB_CONFIG["user"], DB_CONFIG["host"],
            DB_CONFIG["port"], DB_CONFIG["dbname"],
        )
        return conn
    except psycopg2.OperationalError as exc:
        logger.error("Cannot connect to PostgreSQL: %s", exc)
        logger.error(
            "Check your .env values: POSTGRES_HOST=%s PORT=%s DB=%s USER=%s",
            DB_CONFIG["host"], DB_CONFIG["port"],
            DB_CONFIG["dbname"], DB_CONFIG["user"],
        )
        raise


def ensure_schema(conn) -> None:
    """Create raw schema and telegram_messages table if they do not exist."""
    with conn.cursor() as cur:
        cur.execute(DDL_CREATE_SCHEMA)
        cur.execute(DDL_CREATE_TABLE)
        cur.execute(DDL_COMMENT_TABLE)
    conn.commit()
    logger.info("Schema ready: raw.telegram_messages")


def record_to_tuple(record: dict) -> tuple:
    """
    Convert a JSON record dict from the data lake to a tuple matching the
    INSERT column order.  Handles missing keys gracefully with .get() defaults.
    """
    loaded_at = datetime.now(timezone.utc).isoformat()
    return (
        record.get("message_id"),
        record.get("channel_name"),
        record.get("message_date"),
        record.get("message_text"),
        bool(record.get("has_media", False)),
        record.get("media_type"),
        record.get("image_path"),
        int(record.get("views") or 0),
        int(record.get("forwards") or 0),
        record.get("scraped_at"),
        loaded_at,
    )


def load_json_file(json_path: Path) -> list[dict]:
    """
    Load and parse a single JSON file from the data lake.
    Returns an empty list if the file is missing or malformed.
    """
    try:
        with open(json_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, list):
            logger.warning("Expected a JSON array in %s — got %s", json_path, type(data))
            return []
        return data
    except (json.JSONDecodeError, OSError) as exc:
        logger.error("Failed to read %s: %s", json_path, exc)
        return []


def discover_json_files(
    date_filter: str | None = None,
    channel_filter: str | None = None,
) -> list[Path]:
    """
    Walk data/raw/telegram_messages/ and return all matching JSON files.

    Parameters
    ----------
    date_filter    : only include files under this YYYY-MM-DD folder (optional)
    channel_filter : only include files named {channel}.json (optional)
    """
    if not MESSAGES_DIR.exists():
        logger.error(
            "Data lake directory not found: %s\n"
            "Run src/scraper.py first to populate the data lake.",
            MESSAGES_DIR,
        )
        return []

    files: list[Path] = []
    for date_dir in sorted(MESSAGES_DIR.iterdir()):
        if not date_dir.is_dir():
            continue
        if date_filter and date_dir.name != date_filter:
            continue
        for json_file in sorted(date_dir.glob("*.json")):
            if channel_filter and json_file.stem != channel_filter:
                continue
            files.append(json_file)

    logger.info("Discovered %d JSON file(s) to load", len(files))
    return files

# ─────────────────────────────────────────────────────────────────────────────
# 6.  MAIN LOADER
# ─────────────────────────────────────────────────────────────────────────────
def load_files(
    files: list[Path],
    conn,
    batch_size: int = 500,
) -> dict:
    """
    Upsert all records from the given JSON files into raw.telegram_messages.

    Uses psycopg2 execute_values() for efficient batch inserts.
    Commits once per file so a failure in one file does not roll back others.

    Returns
    -------
    dict with counts: {files_processed, records_loaded, records_skipped, errors}
    """
    counts = {
        "files_processed": 0,
        "records_loaded": 0,
        "records_skipped": 0,
        "errors": 0,
    }

    for json_path in files:
        logger.info("Loading: %s", json_path.relative_to(PROJECT_ROOT))
        records = load_json_file(json_path)

        if not records:
            logger.warning("No records in %s — skipping", json_path.name)
            counts["errors"] += 1
            continue

        # Convert records to tuples, skipping any without a message_id
        tuples = []
        for r in records:
            if not r.get("message_id") or not r.get("channel_name"):
                counts["records_skipped"] += 1
                continue
            tuples.append(record_to_tuple(r))

        if not tuples:
            logger.warning("All records in %s missing message_id — skipping", json_path.name)
            continue

        # Batch upsert
        try:
            with conn.cursor() as cur:
                # Process in batches to avoid very large parameter lists
                for i in range(0, len(tuples), batch_size):
                    batch = tuples[i : i + batch_size]
                    execute_values(cur, UPSERT_SQL, batch)
            conn.commit()
            counts["files_processed"] += 1
            counts["records_loaded"] += len(tuples)
            logger.info(
                "  Upserted %d records from %s", len(tuples), json_path.name
            )
        except psycopg2.Error as exc:
            conn.rollback()
            logger.error("Database error loading %s: %s", json_path.name, exc)
            counts["errors"] += 1

    return counts


def print_summary(counts: dict) -> None:
    logger.info("=" * 60)
    logger.info("LOAD COMPLETE")
    logger.info("Files processed  : %d", counts["files_processed"])
    logger.info("Records upserted : %d", counts["records_loaded"])
    logger.info("Records skipped  : %d", counts["records_skipped"])
    logger.info("Errors           : %d", counts["errors"])
    logger.info("=" * 60)
    logger.info("Next step: run dbt inside medical_warehouse/")
    logger.info("  cd medical_warehouse")
    logger.info("  dbt deps && dbt run && dbt test")


# ─────────────────────────────────────────────────────────────────────────────
# 7.  CLI
# ─────────────────────────────────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load raw data lake JSON files into raw.telegram_messages (PostgreSQL).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python src/load_to_postgres.py
  python src/load_to_postgres.py --date 2026-06-28
  python src/load_to_postgres.py --channel CheMed123
  python src/load_to_postgres.py --date 2026-06-28 --channel lobelia4cosmetics
        """,
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        metavar="YYYY-MM-DD",
        help="Only load files from this date partition (default: all dates)",
    )
    parser.add_argument(
        "--channel",
        type=str,
        default=None,
        metavar="NAME",
        help="Only load files for this channel (default: all channels)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    logger.info("=" * 60)
    logger.info("medical-telegram-warehouse | Task 2 Loader")
    logger.info("Run started: %s UTC", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    logger.info("Date filter   : %s", args.date or "all")
    logger.info("Channel filter: %s", args.channel or "all")
    logger.info("=" * 60)
    logger.debug(f"DEBUG: I am about to connect to: {DB_CONFIG['dbname']}")
    files = discover_json_files(date_filter=args.date, channel_filter=args.channel)

    if not files:
        logger.warning(
            "No JSON files found in %s.\n"
            "Run src/scraper.py first to populate the data lake.",
            MESSAGES_DIR,
        )
        sys.exit(0)

    conn = get_connection()
    try:
        ensure_schema(conn)
        counts = load_files(files, conn)
        print_summary(counts)
    finally:
        conn.close()
        logger.debug("Database connection closed.")
