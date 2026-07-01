-- =============================================================================
-- models/marts/fct_image_detections.sql
-- Task 3 — YOLO Object Detection Enrichment
-- 10 Academy Week 8 | Kara Solutions
--
-- FIELDS (exact spec from challenge document)
-- -------------------------------------------
--   message_id        FK to fct_messages
--   channel_key        FK to dim_channels
--   date_key           FK to dim_dates
--   detected_class     YOLO class label (e.g. 'bottle', 'person')
--   confidence_score   Detection confidence 0.0–1.0
--   image_category     'promotional' | 'product_display' | 'lifestyle' | 'other'
--
-- DESIGN NOTES
-- ------------
-- Grain: one row per detected object per message (NOT one row per message).
-- A single promotional image may have multiple detections (e.g. one person
-- + two bottles) — each becomes its own row here, all sharing the same
-- image_category. Messages with NO detected objects still appear as ONE
-- row with detected_class = NULL and image_category = 'other'.
--
-- Source: raw.image_detections, populated by:
--   1. src/yolo_detect.py      → writes data/processed/yolo_detections.csv
--   2. src/load_detections.py  → upserts CSV into raw.image_detections
--
-- JOIN STRATEGY
-- -------------
-- fct_messages does not carry channel_name directly (only channel_key),
-- so we first enrich messages with channel_name via dim_channels in the
-- messages_with_channel CTE. This avoids a correlated subquery in the
-- final JOIN condition and lets PostgreSQL use a single hash join on
-- the composite (message_id, channel_name) key — matching exactly how
-- raw.image_detections was loaded and deduplicated in src/load_detections.py.
-- =============================================================================

WITH detections AS (
    SELECT
        message_id,
        channel_name,
        detection_index,   -- carried through so consumers can distinguish
                            -- multiple same-class detections in one image
        detected_class,
        confidence_score,
        image_category,
        processed_at
    FROM {{ source('raw', 'image_detections') }}
),

messages_with_channel AS (
    SELECT
        f.message_id,
        f.channel_key,
        f.date_key,
        c.channel_name
    FROM {{ ref('fct_messages') }}  f
    INNER JOIN {{ ref('dim_channels') }}  c ON f.channel_key = c.channel_key
)

SELECT
    m.message_id,
    m.channel_key,
    m.date_key,
    d.detection_index,
    d.detected_class,
    d.confidence_score,
    d.image_category,
    d.processed_at

FROM messages_with_channel  m
-- INNER JOIN ensures referential integrity: only messages that exist in
-- the star schema (i.e. passed Task 2 staging filters) can have detection
-- rows here. A detection for a message filtered out upstream is correctly
-- excluded rather than orphaned.
INNER JOIN detections        d  ON m.message_id   = d.message_id
                                AND m.channel_name = d.channel_name
