"""
src/scraper.py
==============
Task 1 — Data Scraping and Collection (Extract & Load)
10 Academy | Week 8 | Kara Solutions — medical-telegram-warehouse

PURPOSE
-------
Scrapes messages and images from public Ethiopian medical Telegram channels
using the Telethon library and writes them to a partitioned raw data lake.

OUTPUT — Data Lake Structure
----------------------------
  data/raw/telegram_messages/YYYY-MM-DD/{channel_name}.json   ← messages
  data/raw/images/{channel_name}/{message_id}.jpg              ← photos
  logs/scraper_YYYY-MM-DD.log                                  ← run log

FIELDS COLLECTED (per message)
-------------------------------
  message_id   | channel_name | message_date | message_text
  has_media    | image_path   | views        | forwards
  media_type   | scraped_at

"""

import asyncio
import json
import logging
import os
import sys
import argparse
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from telethon import TelegramClient, errors
from telethon.tl.types import MessageMediaPhoto, MessageMediaDocument

# ─────────────────────────────────────────────────────────────────────────────
# 0.  BOOTSTRAP — project root on sys.path so this runs from any CWD
# ─────────────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# ─────────────────────────────────────────────────────────────────────────────
# 1.  ENVIRONMENT — load .env from the project root
# ─────────────────────────────────────────────────────────────────────────────
load_dotenv(PROJECT_ROOT / ".env")

API_ID   = os.getenv("TELEGRAM_API_ID")
API_HASH = os.getenv("TELEGRAM_API_HASH")
PHONE    = os.getenv("TELEGRAM_PHONE")

if not all([API_ID, API_HASH, PHONE]):
    raise EnvironmentError(
        "Missing Telegram credentials in .env\n"
        "Required keys: TELEGRAM_API_ID, TELEGRAM_API_HASH, TELEGRAM_PHONE\n"
        "Copy .env.example to .env and fill in your values."
    )

# ─────────────────────────────────────────────────────────────────────────────
# 2.  CHANNELS
#     Three primary channels required by the spec, plus additional Ethiopian
#     medical channels sourced from et.tgstat.com/medicine as instructed.
#     Comment out any channel that is private or unavailable in your region.
# ─────────────────────────────────────────────────────────────────────────────
CHANNELS = [
    # ── Primary channels (required by challenge spec) ──────────────────────
    "CheMed123",            # Medical products
    "lobelia4cosmetics",    # Cosmetics and health products
    "tikvahpharma",         # Pharmaceuticals

    # ── Additional channels (et.tgstat.com/medicine) ───────────────────────
    # Visit https://et.tgstat.com/medicine to discover more active channels.
    # Add their @username (without @) here. The scraper handles private-channel
    # errors gracefully — it logs a warning and moves to the next channel.
    "YeEthiopiaDoctor",     # Ethiopian doctors channel
    "ethio_pharma",         # Ethiopian pharmacy channel
    "EMDIDI",               # Ethiopian Medical & Dental Info
]

# ─────────────────────────────────────────────────────────────────────────────
# 3.  PATH CONSTANTS  — all relative to project root
# ─────────────────────────────────────────────────────────────────────────────
DATA_ROOT    = PROJECT_ROOT / "data" / "raw"
MESSAGES_DIR = DATA_ROOT / "telegram_messages"
IMAGES_DIR   = DATA_ROOT / "images"
LOGS_DIR     = PROJECT_ROOT / "logs"
SESSION_FILE = PROJECT_ROOT / "telegram_session"   # .session extension added by Telethon

# Telethon rate-limit settings
REQUEST_DELAY   = 1.5   # seconds between message batches  (conservative)
DOWNLOAD_DELAY  = 0.5   # seconds between image downloads
BATCH_SIZE      = 100   # messages per iter_messages() call

# ─────────────────────────────────────────────────────────────────────────────
# 4.  LOGGING  — console + rotating daily file in logs/
# ─────────────────────────────────────────────────────────────────────────────
def setup_logging() -> logging.Logger:
    """Configure a logger that writes to both console and a daily log file."""
    LOGS_DIR.mkdir(parents=True, exist_ok=True)

    log_filename = LOGS_DIR / f"scraper_{datetime.now().strftime('%Y-%m-%d')}.log"

    log_format = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    date_format = "%Y-%m-%d %H:%M:%S"

    logger = logging.getLogger("scraper")
    logger.setLevel(logging.DEBUG)

    # Avoid adding duplicate handlers if module is re-imported
    if logger.handlers:
        return logger

    # File handler — DEBUG and above
    fh = logging.FileHandler(log_filename, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(logging.Formatter(log_format, datefmt=date_format))

    # Console handler — INFO and above (keeps terminal output clean)
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter(log_format, datefmt=date_format))

    logger.addHandler(fh)
    logger.addHandler(ch)

    return logger


logger = setup_logging()


# ─────────────────────────────────────────────────────────────────────────────
# 5.  HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def ensure_dirs(*paths: Path) -> None:
    """Create one or more directories (and parents) if they do not exist."""
    for p in paths:
        p.mkdir(parents=True, exist_ok=True)


def message_date_str(msg) -> str:
    """Return the message date as a YYYY-MM-DD string (UTC)."""
    dt = msg.date
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.strftime("%Y-%m-%d")


def safe_channel_name(channel_username: str) -> str:
    """
    Strip leading '@' and replace characters that are invalid in folder names
    on Windows  ( backslash / colon * ? double-quote < > pipe ).
    """
    name = channel_username.lstrip("@")
    for ch in ["\\", "/", ":", "*", "?", '"', "<", ">", "|"]:
        name = name.replace(ch, "_")
    return name


def get_output_path(channel_name: str, date_str: str) -> Path:
    """
    Return the full path for the JSON data lake file.
    Pattern: data/raw/telegram_messages/YYYY-MM-DD/{channel_name}.json
    """
    date_dir = MESSAGES_DIR / date_str
    date_dir.mkdir(parents=True, exist_ok=True)
    return date_dir / f"{channel_name}.json"


def load_existing_data(json_path: Path) -> dict:
    """
    Load existing JSON data for the day if the file already exists.
    This allows resuming an interrupted scrape without losing earlier work.
    Returns a dict keyed by str(message_id) for O(1) deduplication.
    """
    if json_path.exists():
        try:
            with open(json_path, "r", encoding="utf-8") as f:
                records = json.load(f)
            logger.debug("Loaded %d existing records from %s", len(records), json_path)
            return {str(r["message_id"]): r for r in records}
        except (json.JSONDecodeError, KeyError) as exc:
            logger.warning("Could not load existing file %s: %s", json_path, exc)
    return {}


def save_data(records: dict, json_path: Path) -> None:
    """
    Persist records to the JSON data lake file.
    Writes a pretty-printed JSON array preserving original API structure.
    """
    sorted_records = sorted(records.values(), key=lambda r: r["message_id"])
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(sorted_records, f, ensure_ascii=False, indent=2, default=str)
    logger.debug("Saved %d records → %s", len(sorted_records), json_path)


def build_record(msg, channel_name: str, image_path: str | None) -> dict:
    """
    Extract all required fields from a Telethon Message object and return a
    flat dict matching the challenge document's data schema.

    Fields:
        message_id    — unique message identifier
        channel_name  — Telegram channel username (without @)
        message_date  — ISO-8601 UTC timestamp
        message_text  — full text content (None if media-only)
        has_media     — True if message contains any media
        media_type    — 'photo' | 'document' | 'other' | None
        image_path    — relative path to downloaded image (photos only)
        views         — view count (integer, 0 if unavailable)
        forwards      — forward count (integer, 0 if unavailable)
        scraped_at    — UTC timestamp when this record was scraped
    """
    # Determine media type
    media_type = None
    if msg.media:
        if isinstance(msg.media, MessageMediaPhoto):
            media_type = "photo"
        elif isinstance(msg.media, MessageMediaDocument):
            media_type = "document"
        else:
            media_type = "other"

    # Normalise the message date to ISO-8601 UTC
    msg_dt = msg.date
    if msg_dt and msg_dt.tzinfo is None:
        msg_dt = msg_dt.replace(tzinfo=timezone.utc)

    return {
        "message_id":   msg.id,
        "channel_name": channel_name,
        "message_date": msg_dt.isoformat() if msg_dt else None,
        "message_text": msg.message or None,
        "has_media":    bool(msg.media),
        "media_type":   media_type,
        "image_path":   image_path,
        "views":        msg.views or 0,
        "forwards":     msg.forwards or 0,
        "scraped_at":   datetime.now(timezone.utc).isoformat(),
    }


# ─────────────────────────────────────────────────────────────────────────────
# 6.  CORE SCRAPER
# ─────────────────────────────────────────────────────────────────────────────

async def download_image(
    client: TelegramClient,
    msg,
    channel_name: str,
) -> str | None:
    """
    Download the photo attached to a message.

    Saves to: data/raw/images/{channel_name}/{message_id}.jpg
    Returns the relative path string (relative to project root) or None on failure.
    """
    img_dir = IMAGES_DIR / channel_name
    img_dir.mkdir(parents=True, exist_ok=True)
    img_path = img_dir / f"{msg.id}.jpg"

    # Skip download if image already exists (idempotent)
    if img_path.exists():
        logger.debug("Image already exists, skipping: %s", img_path)
        return str(img_path.relative_to(PROJECT_ROOT))

    try:
        await client.download_media(msg.media, file=str(img_path))
        await asyncio.sleep(DOWNLOAD_DELAY)
        logger.debug("Downloaded image → %s", img_path)
        return str(img_path.relative_to(PROJECT_ROOT))

    except errors.FloodWaitError as exc:
        logger.warning(
            "FloodWaitError downloading image for msg %d — waiting %ds",
            msg.id, exc.seconds
        )
        await asyncio.sleep(exc.seconds + 5)
        return None

    except Exception as exc:  # noqa: BLE001
        logger.error("Failed to download image for msg %d: %s", msg.id, exc)
        return None


async def scrape_channel(
    client: TelegramClient,
    channel_username: str,
    limit: int | None = None,
) -> dict[str, int]:
    """
    Scrape all messages from a single Telegram channel.

    Strategy
    --------
    - Uses iter_messages() to walk the channel's history in reverse-chronological
      order (newest → oldest), which is the Telegram API default.
    - Groups records into per-day buckets and writes one JSON file per day.
    - Deduplicates against any existing JSON files so the scraper is resumable.
    - Handles FloodWaitError by sleeping the required seconds + a 5-second buffer.

    Parameters
    ----------
    client           : authenticated TelegramClient
    channel_username : channel handle without '@'
    limit            : max messages to fetch (None = all history)

    Returns
    -------
    dict with counts: {total, saved, images_downloaded, skipped}
    """
    channel_name = safe_channel_name(channel_username)
    logger.info("━━━ Starting scrape: @%s ━━━", channel_username)

    # Resolve entity once — raises ValueError for private/non-existent channels
    try:
        entity = await client.get_entity(channel_username)
        logger.info("Resolved channel: %s (id=%s)", entity.title, entity.id)
    except ValueError as exc:
        logger.error("Cannot resolve channel @%s: %s", channel_username, exc)
        return {"total": 0, "saved": 0, "images_downloaded": 0, "skipped": 0}
    except errors.ChannelPrivateError:
        logger.error("Channel @%s is private — skipping", channel_username)
        return {"total": 0, "saved": 0, "images_downloaded": 0, "skipped": 0}

    # In-memory store keyed by date_str → {message_id: record}
    daily_buckets: dict[str, dict] = {}

    # Pre-load any existing JSON files for today to support resume
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    today_path = get_output_path(channel_name, today_str)
    daily_buckets[today_str] = load_existing_data(today_path)

    counts = {"total": 0, "saved": 0, "images_downloaded": 0, "skipped": 0}

    try:
        async for msg in client.iter_messages(
            entity,
            limit=limit,
            reverse=False,   # newest first (default) — safer for partial scrapes
        ):
            counts["total"] += 1
            date_str = message_date_str(msg)

            # Initialise bucket for this date and load any existing data
            if date_str not in daily_buckets:
                existing_path = get_output_path(channel_name, date_str)
                daily_buckets[date_str] = load_existing_data(existing_path)

            bucket = daily_buckets[date_str]

            # Deduplication — skip if already scraped
            msg_key = str(msg.id)
            if msg_key in bucket:
                counts["skipped"] += 1
                continue

            # Download image if message contains a photo
            image_path = None
            if msg.media and isinstance(msg.media, MessageMediaPhoto):
                image_path = await download_image(client, msg, channel_name)
                if image_path:
                    counts["images_downloaded"] += 1

            # Build and store the record
            record = build_record(msg, channel_name, image_path)
            bucket[msg_key] = record
            counts["saved"] += 1

            # Progress log every 100 messages
            if counts["total"] % 100 == 0:
                logger.info(
                    "@%s — processed %d messages (saved=%d, images=%d, skipped=%d)",
                    channel_username,
                    counts["total"],
                    counts["saved"],
                    counts["images_downloaded"],
                    counts["skipped"],
                )

            # Polite delay between requests to avoid rate limiting
            await asyncio.sleep(REQUEST_DELAY)

    except errors.FloodWaitError as exc:
        wait = exc.seconds + 10
        logger.warning(
            "FloodWaitError on @%s — Telegram says wait %ds. "
            "Sleeping %ds then saving partial results.",
            channel_username, exc.seconds, wait
        )
        await asyncio.sleep(wait)

    except errors.ChannelPrivateError:
        logger.error("@%s became private mid-scrape — saving what we have.", channel_username)

    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Unexpected error scraping @%s after %d messages: %s",
            channel_username, counts["total"], exc
        )

    finally:
        # Always persist everything collected so far, even on error
        _flush_buckets(daily_buckets, channel_name)
        logger.info(
            "━━━ Finished @%s | total=%d saved=%d images=%d skipped=%d ━━━",
            channel_username,
            counts["total"],
            counts["saved"],
            counts["images_downloaded"],
            counts["skipped"],
        )

    return counts


def _flush_buckets(daily_buckets: dict, channel_name: str) -> None:
    """
    Write all in-memory daily buckets to their respective JSON files.
    Called in the finally block so data is never lost on error.
    """
    for date_str, bucket in daily_buckets.items():
        if bucket:
            json_path = get_output_path(channel_name, date_str)
            save_data(bucket, json_path)
            logger.debug(
                "Flushed %d records → %s", len(bucket), json_path
            )


# ─────────────────────────────────────────────────────────────────────────────
# 7.  MAIN ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

async def main(channels: list[str], limit: int | None) -> None:
    """
    Authenticate with Telegram and scrape each channel sequentially.
    Sequential (not concurrent) to stay well within Telegram's rate limits.
    """
    ensure_dirs(MESSAGES_DIR, IMAGES_DIR, LOGS_DIR)

    logger.info("=" * 65)
    logger.info("medical-telegram-warehouse | Task 1 Scraper")
    logger.info("Run started: %s UTC", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    logger.info("Channels   : %s", ", ".join(channels))
    logger.info("Limit      : %s", limit if limit else "all messages")
    logger.info("=" * 65)

    # Session file lives at project root — add telegram_session.session to .gitignore
    async with TelegramClient(
        str(SESSION_FILE),
        int(API_ID),
        API_HASH,
    ) as client:

        await client.start(phone=PHONE)
        me = await client.get_me()
        logger.info(
            "Authenticated as: %s %s (@%s)",
            me.first_name,
            me.last_name or "",
            me.username or "no-username",
        )

        grand_total = {"total": 0, "saved": 0, "images_downloaded": 0, "skipped": 0}

        for channel in channels:
            try:
                result = await scrape_channel(client, channel, limit=limit)
                for k in grand_total:
                    grand_total[k] += result.get(k, 0)

                # 3-second pause between channels (extra safety margin)
                if channel != channels[-1]:
                    logger.info("Pausing 3s before next channel...")
                    await asyncio.sleep(3)

            except Exception as exc:  # noqa: BLE001
                logger.exception("Fatal error processing @%s: %s", channel, exc)

        logger.info("=" * 65)
        logger.info("SCRAPE COMPLETE")
        logger.info(
            "Total messages processed : %d", grand_total["total"]
        )
        logger.info(
            "New records saved        : %d", grand_total["saved"]
        )
        logger.info(
            "Images downloaded        : %d", grand_total["images_downloaded"]
        )
        logger.info(
            "Duplicate records skipped: %d", grand_total["skipped"]
        )
        logger.info("=" * 65)
        logger.info(
            "Data lake: %s",
            MESSAGES_DIR.relative_to(PROJECT_ROOT)
        )
        logger.info(
            "Images   : %s",
            IMAGES_DIR.relative_to(PROJECT_ROOT)
        )
        logger.info(
            "Logs     : %s",
            LOGS_DIR.relative_to(PROJECT_ROOT)
        )


# ─────────────────────────────────────────────────────────────────────────────
# 8.  CLI  — python src/scraper.py [--limit N] [--channel NAME]
# ─────────────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Scrape Ethiopian medical Telegram channels into the raw data lake.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python src/scraper.py                        # scrape all channels, full history
  python src/scraper.py --limit 500            # 500 most recent messages per channel
  python src/scraper.py --channel CheMed123    # single channel only
  python src/scraper.py --channel CheMed123 --limit 100
        """,
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        metavar="N",
        help="Maximum number of messages to fetch per channel (default: all)",
    )
    parser.add_argument(
        "--channel",
        type=str,
        default=None,
        metavar="NAME",
        help="Scrape a single channel instead of all (e.g. CheMed123)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    channels_to_scrape = CHANNELS
    if args.channel:
        ch = args.channel.lstrip("@")
        if ch not in CHANNELS:
            logger.warning(
                "@%s is not in the default channel list but will be scraped anyway.", ch
            )
        channels_to_scrape = [ch]

    asyncio.run(main(channels_to_scrape, args.limit))
