"""
src/yolo_detect.py
===================
Task 3 — Data Enrichment with Object Detection (YOLOv8)
10 Academy | Week 8 | Kara Solutions — medical-telegram-warehouse

PURPOSE
-------
Scans every image downloaded in Task 1, runs YOLOv8 nano object detection,
classifies each image using a business rule, and writes results to a CSV
ready for loading into the warehouse (Task 3 integration step).

INPUT
-----
  data/raw/images/{channel_name}/{message_id}.jpg

OUTPUT
------
  data/processed/yolo_detections.csv
  logs/yolo_detect_YYYY-MM-DD.log

CLASSIFICATION SCHEME (per challenge spec)
-------------------------------------------
  promotional      — person + product-like object detected together
  product_display  — product-like object (bottle/container), no person
  lifestyle        — person detected, no product-like object
  other            — neither detected

"Product-like" objects are approximated using COCO classes that plausibly
represent medical/cosmetic product containers: bottle, cup, vase. This is
the standard workaround when using a general-purpose pretrained model for
a domain-specific task — see the Limitations discussion in the report.

USAGE
-----
  python src/yolo_detect.py                     # process all images
  python src/yolo_detect.py --channel CheMed123  # single channel
  python src/yolo_detect.py --conf 0.35          # custom confidence threshold
  python src/yolo_detect.py --device cpu         # force CPU (default on laptops)
"""

import argparse
import csv
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from ultralytics import YOLO

# ─────────────────────────────────────────────────────────────────────────────
# 0.  BOOTSTRAP
# ─────────────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# ─────────────────────────────────────────────────────────────────────────────
# 1.  PATHS
# ─────────────────────────────────────────────────────────────────────────────
IMAGES_DIR    = PROJECT_ROOT / "data" / "raw" / "images"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
LOGS_DIR      = PROJECT_ROOT / "logs"
OUTPUT_CSV    = PROCESSED_DIR / "yolo_detections.csv"

# ─────────────────────────────────────────────────────────────────────────────
# 2.  MODEL CONFIG  — YOLOv8 nano, per challenge spec
# ─────────────────────────────────────────────────────────────────────────────
MODEL_NAME = "yolov8n.pt"     # nano model — efficient on standard laptops
DEFAULT_CONFIDENCE = 0.25     # YOLOv8 default detection confidence threshold

# COCO class names that plausibly represent a product container in a
# medical/cosmetic Telegram post. YOLOv8n is trained on COCO-80, which has
# no "medicine box" or "pill bottle" class — this is the closest proxy set.
PRODUCT_LIKE_CLASSES = {"bottle", "cup", "vase"}
PERSON_CLASS = "person"

# ─────────────────────────────────────────────────────────────────────────────
# 3.  LOGGING
# ─────────────────────────────────────────────────────────────────────────────
def setup_logging() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOGS_DIR / f"yolo_detect_{datetime.now().strftime('%Y-%m-%d')}.log"
    fmt = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    logger = logging.getLogger("yolo_detect")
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
# 4.  HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def discover_images(channel_filter: str | None = None) -> list[Path]:
    """
    Walk data/raw/images/{channel_name}/{message_id}.jpg and return all
    image paths, matching the exact structure produced by Task 1's scraper.
    """
    if not IMAGES_DIR.exists():
        logger.error(
            "Images directory not found: %s\n"
            "Run src/scraper.py first to populate the image data lake.",
            IMAGES_DIR,
        )
        return []

    images: list[Path] = []
    for channel_dir in sorted(IMAGES_DIR.iterdir()):
        if not channel_dir.is_dir():
            continue
        if channel_filter and channel_dir.name != channel_filter:
            continue
        for img_path in sorted(channel_dir.glob("*.jpg")):
            images.append(img_path)

    logger.info("Discovered %d image(s) to process", len(images))
    return images


def extract_message_id(img_path: Path) -> int | None:
    """
    Extract message_id from the filename {message_id}.jpg.
    Returns None if the filename is not a valid integer (defensive parsing).
    """
    try:
        return int(img_path.stem)
    except ValueError:
        logger.warning("Could not parse message_id from filename: %s", img_path.name)
        return None


def classify_image(detected_classes: set[str]) -> str:
    """
    Apply the challenge spec's classification rule based on the SET of
    distinct object classes detected in one image (deduplicated — multiple
    bottles in one image still count as one 'product-like' signal).

    Rules (exact spec order matters: promotional checked first):
        promotional      = has person AND has product-like object
        product_display  = has product-like object, no person
        lifestyle         = has person, no product-like object
        other             = neither
    """
    has_person  = PERSON_CLASS in detected_classes
    has_product = bool(detected_classes & PRODUCT_LIKE_CLASSES)

    if has_person and has_product:
        return "promotional"
    elif has_product:
        return "product_display"
    elif has_person:
        return "lifestyle"
    else:
        return "other"


def run_detection(
    model: YOLO,
    img_path: Path,
    conf_threshold: float,
    device: str,
) -> list[dict]:
    """
    Run YOLOv8 inference on a single image.

    Returns a list of per-object detection dicts:
        [{detected_class, confidence_score}, ...]
    Returns an empty list if inference fails or no objects are detected.
    """
    try:
        results = model.predict(
            source=str(img_path),
            conf=conf_threshold,
            device=device,
            verbose=False,
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("YOLO inference failed for %s: %s", img_path.name, exc)
        return []

    detections = []
    for result in results:
        if result.boxes is None:
            continue
        for box in result.boxes:
            class_id   = int(box.cls[0])
            class_name = model.names[class_id]
            confidence = float(box.conf[0])
            detections.append({
                "detected_class":   class_name,
                "confidence_score": round(confidence, 4),
            })

    return detections


# ─────────────────────────────────────────────────────────────────────────────
# 5.  MAIN PIPELINE
# ─────────────────────────────────────────────────────────────────────────────

def process_images(
    images: list[Path],
    model: YOLO,
    conf_threshold: float,
    device: str,
) -> list[dict]:
    """
    Run detection on every image and build the final CSV row list.

    OUTPUT SCHEMA (one row per detected object, not per image):
        message_id, channel_name, image_path, detected_class,
        confidence_score, image_category, processed_at

    Design note: storing one row per detected object (rather than one row
    per image) preserves full granularity — the dbt model can later decide
    whether to keep all detections or pick the highest-confidence one per
    image. image_category is computed once per image and repeated across
    all its detection rows for convenience.
    """
    csv_rows: list[dict] = []
    images_with_no_detections = 0
    images_failed = 0

    for i, img_path in enumerate(images, start=1):
        channel_name = img_path.parent.name
        message_id   = extract_message_id(img_path)

        if message_id is None:
            images_failed += 1
            continue

        detections = run_detection(model, img_path, conf_threshold, device)

        if not detections:
            images_with_no_detections += 1
            # Still emit one row so the image is represented in the CSV
            # with image_category = 'other' (no objects detected at all).
            # detection_index = 0 for the single "no detection" placeholder row.
            csv_rows.append({
                "message_id":       message_id,
                "channel_name":     channel_name,
                "image_path":       str(img_path.relative_to(PROJECT_ROOT)),
                "detection_index":  0,
                "detected_class":   None,
                "confidence_score": None,
                "image_category":   "other",
                "processed_at":     datetime.now(timezone.utc).isoformat(),
            })
        else:
            distinct_classes = {d["detected_class"] for d in detections}
            category = classify_image(distinct_classes)

            # detection_index disambiguates multiple objects of the SAME class
            # detected in the SAME image (e.g. two bottles in one photo).
            # Without this, two 'bottle' rows for the same message_id would
            # share an identical (message_id, channel_name, detected_class,
            # image_path) key, causing a CardinalityViolation on upsert.
            for idx, d in enumerate(detections, start=1):
                csv_rows.append({
                    "message_id":       message_id,
                    "channel_name":     channel_name,
                    "image_path":       str(img_path.relative_to(PROJECT_ROOT)),
                    "detection_index":  idx,
                    "detected_class":   d["detected_class"],
                    "confidence_score": d["confidence_score"],
                    "image_category":   category,
                    "processed_at":     datetime.now(timezone.utc).isoformat(),
                })

        if i % 50 == 0:
            logger.info("Processed %d / %d images...", i, len(images))

    logger.info(
        "Detection complete: %d images processed, %d with no detections, %d failed",
        len(images), images_with_no_detections, images_failed,
    )
    return csv_rows


def write_csv(rows: list[dict]) -> None:
    """Write detection results to data/processed/yolo_detections.csv."""
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    fieldnames = [
        "message_id", "channel_name", "image_path", "detection_index",
        "detected_class", "confidence_score", "image_category", "processed_at",
    ]

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    logger.info("Wrote %d rows → %s", len(rows), OUTPUT_CSV)


def print_summary(rows: list[dict]) -> None:
    """Print a category breakdown summary to the console/log."""
    from collections import Counter

    # Count distinct images per category (not detection rows)
    seen_images = {}
    for r in rows:
        seen_images[r["message_id"]] = r["image_category"]

    category_counts = Counter(seen_images.values())

    logger.info("=" * 60)
    logger.info("CLASSIFICATION SUMMARY")
    for category in ["promotional", "product_display", "lifestyle", "other"]:
        logger.info("  %-18s: %d images", category, category_counts.get(category, 0))
    logger.info("=" * 60)


# ─────────────────────────────────────────────────────────────────────────────
# 6.  CLI
# ─────────────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run YOLOv8 object detection on Telegram images and classify them.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python src/yolo_detect.py
  python src/yolo_detect.py --channel CheMed123
  python src/yolo_detect.py --conf 0.35 --device cpu
        """,
    )
    parser.add_argument(
        "--channel", type=str, default=None, metavar="NAME",
        help="Process images from a single channel only (default: all channels)",
    )
    parser.add_argument(
        "--conf", type=float, default=DEFAULT_CONFIDENCE, metavar="0.0-1.0",
        help=f"Detection confidence threshold (default: {DEFAULT_CONFIDENCE})",
    )
    parser.add_argument(
        "--device", type=str, default="cpu", choices=["cpu", "cuda", "mps"],
        help="Inference device. Use 'cpu' on standard laptops (default), "
             "'cuda' if you have an NVIDIA GPU, 'mps' on Apple Silicon.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    logger.info("=" * 60)
    logger.info("medical-telegram-warehouse | Task 3 YOLO Detection")
    logger.info("Run started: %s UTC", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    logger.info("Model      : %s", MODEL_NAME)
    logger.info("Confidence : %.2f", args.conf)
    logger.info("Device     : %s", args.device)
    logger.info("Channel    : %s", args.channel or "all")
    logger.info("=" * 60)

    images = discover_images(channel_filter=args.channel)

    if not images:
        logger.warning(
            "No images found in %s.\n"
            "Run src/scraper.py first to populate the image data lake.",
            IMAGES_DIR,
        )
        sys.exit(0)

    logger.info("Loading YOLOv8 model: %s (downloads automatically on first run)", MODEL_NAME)
    model = YOLO(MODEL_NAME)

    rows = process_images(images, model, args.conf, args.device)
    write_csv(rows)
    print_summary(rows)

    logger.info("Next step: python src/load_detections.py")
