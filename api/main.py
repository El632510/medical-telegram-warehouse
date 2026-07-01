"""
api/main.py

FastAPI application for Task 4 — Analytical API.
Medical Telegram Warehouse — 10 Academy Week 8 Challenge.

Queries the `raw_marts` schema produced by dbt (Task 2/3):
    raw_marts.dim_channels
    raw_marts.dim_dates
    raw_marts.fct_messages
    raw_marts.fct_image_detections

Run locally:
    uvicorn api.main:app --reload
Then open http://127.0.0.1:8000/docs
"""

from fastapi import FastAPI, Depends, HTTPException, Query, Path
from sqlalchemy import text
from sqlalchemy.orm import Session

from .database import get_db
from . import schemas

app = FastAPI(
    title="Medical Telegram Warehouse — Analytical API",
    description=(
        "Exposes analytical insights derived from Ethiopian medical Telegram "
        "channels, built on a dbt star schema (dim_channels, dim_dates, "
        "fct_messages, fct_image_detections)."
    ),
    version="1.0.0",
)

# Stopwords filtered out of the top-products word frequency query.
# Extend this list as you spot noisy terms in your actual data.
STOPWORDS = {
    "the", "and", "for", "with", "from", "this", "that", "are", "was",
    "you", "your", "have", "has", "our", "all", "now", "new", "price",
    "call", "available", "order", "contact", "free", "delivery", "http",
    "https", "www", "com", "also", "will", "more", "than", "only", "they",
}


# -------------------------------------------------------------------------
# Health check
# -------------------------------------------------------------------------
@app.get("/", tags=["health"])
def root():
    return {"status": "ok", "service": "medical-telegram-warehouse-api"}


# -------------------------------------------------------------------------
# Endpoint 1 — Top Products
# GET /api/reports/top-products?limit=10
# -------------------------------------------------------------------------
@app.get(
    "/api/reports/top-products",
    response_model=schemas.TopProductsResponse,
    tags=["reports"],
    summary="Most frequently mentioned terms/products across all channels",
)
def top_products(
    limit: int = Query(10, ge=1, le=100, description="Number of top terms to return"),
    db: Session = Depends(get_db),
):
    """
    Tokenises message_text from fct_messages, strips punctuation,
    filters stopwords and short tokens, and ranks by mention count.
    """
    sql = text(
        """
        WITH tokens AS (
            SELECT lower(unnest(regexp_split_to_array(
                       regexp_replace(message_text, '[^a-zA-Z0-9\\s]', ' ', 'g'),
                       '\\s+'
                   ))) AS term
            FROM raw_marts.fct_messages
            WHERE message_text IS NOT NULL
              AND message_text <> ''
        )
        SELECT term, COUNT(*) AS mention_count
        FROM tokens
        WHERE length(term) > 3
          AND term NOT IN :stopwords
        GROUP BY term
        ORDER BY mention_count DESC
        LIMIT :limit
        """
    )
    rows = db.execute(
        sql, {"limit": limit, "stopwords": tuple(STOPWORDS)}
    ).mappings().all()

    return schemas.TopProductsResponse(
        limit=limit,
        results=[schemas.TopProduct(**row) for row in rows],
    )


# -------------------------------------------------------------------------
# Endpoint 2 — Channel Activity
# GET /api/channels/{channel_name}/activity
# -------------------------------------------------------------------------
@app.get(
    "/api/channels/{channel_name}/activity",
    response_model=schemas.ChannelActivityResponse,
    tags=["channels"],
    summary="Posting activity and daily trends for a specific channel",
)
def channel_activity(
    channel_name: str = Path(
        ..., description="Exact channel_name as stored in dim_channels"
    ),
    db: Session = Depends(get_db),
):
    # Pull channel metadata from dim_channels
    channel_row = db.execute(
        text(
            """
            SELECT channel_name, channel_type, first_post_date,
                   last_post_date, total_posts, avg_views
            FROM raw_marts.dim_channels
            WHERE channel_name = :channel_name
            """
        ),
        {"channel_name": channel_name},
    ).mappings().first()

    if channel_row is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Channel '{channel_name}' not found in dim_channels. "
                "Check the exact name with: "
                "SELECT DISTINCT channel_name FROM raw_marts.dim_channels;"
            ),
        )

    # Daily activity — date comes from dim_dates via date_key
    daily_rows = db.execute(
        text(
            """
            SELECT d.full_date    AS full_date,
                   COUNT(*)       AS message_count,
                   SUM(f.views)   AS total_views,
                   AVG(f.views)   AS avg_views
            FROM raw_marts.fct_messages  f
            JOIN raw_marts.dim_channels  c ON f.channel_key = c.channel_key
            JOIN raw_marts.dim_dates     d ON f.date_key    = d.date_key
            WHERE c.channel_name = :channel_name
            GROUP BY d.full_date
            ORDER BY d.full_date
            """
        ),
        {"channel_name": channel_name},
    ).mappings().all()

    return schemas.ChannelActivityResponse(
        channel_name=channel_row["channel_name"],
        channel_type=channel_row["channel_type"],
        first_post_date=channel_row["first_post_date"],
        last_post_date=channel_row["last_post_date"],
        total_posts=channel_row["total_posts"],
        avg_views=float(channel_row["avg_views"] or 0),
        daily_activity=[schemas.ChannelActivityDaily(**row) for row in daily_rows],
    )


# -------------------------------------------------------------------------
# Endpoint 3 — Message Search
# GET /api/search/messages?query=paracetamol&limit=20
# -------------------------------------------------------------------------
@app.get(
    "/api/search/messages",
    response_model=schemas.MessageSearchResponse,
    tags=["search"],
    summary="Search messages containing a specific keyword",
)
def search_messages(
    query: str = Query(
        ..., min_length=2, description="Keyword to search for, e.g. 'paracetamol'"
    ),
    limit: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    # scraped_at is used as the message timestamp (no separate message_date
    # column exists on fct_messages per the verified schema).
    sql = text(
        """
        SELECT f.message_id,
               c.channel_name,
               f.scraped_at   AS message_date,
               f.message_text,
               f.views,
               f.forwards,
               f.has_image
        FROM raw_marts.fct_messages  f
        JOIN raw_marts.dim_channels  c ON f.channel_key = c.channel_key
        WHERE f.message_text ILIKE :pattern
        ORDER BY f.scraped_at DESC
        LIMIT :limit
        """
    )
    rows = db.execute(
        sql, {"pattern": f"%{query}%", "limit": limit}
    ).mappings().all()

    return schemas.MessageSearchResponse(
        query=query,
        limit=limit,
        result_count=len(rows),
        results=[schemas.MessageSearchResult(**row) for row in rows],
    )


# -------------------------------------------------------------------------
# Endpoint 4 — Visual Content Stats
# GET /api/reports/visual-content
# -------------------------------------------------------------------------
@app.get(
    "/api/reports/visual-content",
    response_model=schemas.VisualContentResponse,
    tags=["reports"],
    summary="Image usage and YOLO detection category stats across channels",
)
def visual_content_stats(db: Session = Depends(get_db)):
    # fct_image_detections has one row per detected object (detection_index),
    # so category counts here are detection-level, not message-level.
    sql = text(
        """
        SELECT
            c.channel_name,
            COUNT(DISTINCT f.message_id)
                AS total_messages,
            COUNT(DISTINCT f.message_id) FILTER (WHERE f.has_image)
                AS messages_with_image,
            ROUND(
                100.0
                * COUNT(DISTINCT f.message_id) FILTER (WHERE f.has_image)
                / NULLIF(COUNT(DISTINCT f.message_id), 0),
                2
            ) AS image_share_pct,
            COUNT(*) FILTER (WHERE d.image_category = 'promotional')
                AS promotional_count,
            COUNT(*) FILTER (WHERE d.image_category = 'product_display')
                AS product_display_count,
            COUNT(*) FILTER (WHERE d.image_category = 'lifestyle')
                AS lifestyle_count,
            COUNT(*) FILTER (WHERE d.image_category = 'other')
                AS other_count
        FROM raw_marts.fct_messages        f
        JOIN raw_marts.dim_channels        c ON f.channel_key = c.channel_key
        LEFT JOIN raw_marts.fct_image_detections d ON d.message_id = f.message_id
        GROUP BY c.channel_name
        ORDER BY messages_with_image DESC
        """
    )
    rows = db.execute(sql).mappings().all()

    return schemas.VisualContentResponse(
        results=[schemas.VisualContentStat(**row) for row in rows]
    )
