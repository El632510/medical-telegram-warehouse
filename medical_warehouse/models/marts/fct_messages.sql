-- =============================================================================
-- models/marts/fct_messages.sql
-- Task 2 — Fact Table: Messages
-- 10 Academy Week 8 | Kara Solutions
--
-- FIELDS (exact spec from challenge document)
-- -------------------------------------------
--   message_id      natural key from Telegram
--   channel_key     FK → dim_channels.channel_key
--   date_key        FK → dim_dates.date_key
--   message_text    cleaned text content
--   message_length  character count
--   views           view count
--   forwards        forward count
--   has_image       TRUE if photo was downloaded
--
-- DESIGN NOTES
-- ------------
-- The fact table is the central table in the star schema.
-- It references dim_channels and dim_dates via surrogate keys.
-- message_id is retained as a degenerate dimension — it carries no
-- descriptive attributes but allows drill-through to the raw table.
-- Grain: one row per Telegram message.
-- =============================================================================

WITH staged AS (
    SELECT * FROM {{ ref('stg_telegram_messages') }}
),

channels AS (
    SELECT channel_key, channel_name
    FROM {{ ref('dim_channels') }}
),

dates AS (
    SELECT date_key, full_date
    FROM {{ ref('dim_dates') }}
)

SELECT
    -- ── Degenerate dimension (natural key) ───────────────────────────────
    s.message_id,

    -- ── Foreign keys to dimension tables ────────────────────────────────
    c.channel_key,
    d.date_key,

    -- ── Message content ──────────────────────────────────────────────────
    s.message_text,
    s.message_length,

    -- ── Engagement metrics (additive facts) ──────────────────────────────
    s.views,
    s.forwards,

    -- ── Media flag ───────────────────────────────────────────────────────
    s.has_image,

    -- ── Audit ────────────────────────────────────────────────────────────
    s.scraped_at

FROM staged          s
-- INNER JOINs ensure referential integrity —
-- messages with unmatchable channel or date are excluded, which signals
-- a data quality issue to investigate rather than silently loading bad data.
INNER JOIN channels  c  ON s.channel_name     = c.channel_name
INNER JOIN dates     d  ON s.message_date_day = d.full_date
