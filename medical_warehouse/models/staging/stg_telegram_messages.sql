-- =============================================================================
-- models/staging/stg_telegram_messages.sql
-- Task 2 — Staging Layer
-- 10 Academy Week 8 | Kara Solutions
--
-- PURPOSE
-- -------
-- Cleans and standardises raw.telegram_messages ready for dimensional modeling.
-- This model runs as a VIEW (cheap, always reflects latest raw data).
--
-- TRANSFORMATIONS APPLIED
-- -----------------------
--   1. Cast message_date to TIMESTAMPTZ (already correct, but explicit cast
--      guards against any loader type drift)
--   2. Strip whitespace from text fields
--   3. Filter out records with NULL message_id or channel_name (hard invalids)
--   4. Derive message_length (character count of cleaned text)
--   5. Derive has_image flag (TRUE when image_path is not null)
--   6. Normalise views / forwards to 0 where NULL
--   7. Rename to consistent snake_case column names
-- =============================================================================

WITH source AS (
    -- Pull every row from the raw loader table
    SELECT * FROM {{ source('raw', 'telegram_messages') }}
),

cleaned AS (
    SELECT
        -- ── Identifiers ──────────────────────────────────────────────────
        message_id::BIGINT                          AS message_id,
        TRIM(channel_name)                          AS channel_name,

        -- ── Timestamps ───────────────────────────────────────────────────
        message_date::TIMESTAMPTZ                   AS message_date,
        DATE(message_date AT TIME ZONE 'UTC')       AS message_date_day,  -- date-only for FK join to dim_dates

        -- ── Text content ─────────────────────────────────────────────────
        TRIM(message_text)                          AS message_text,

        -- Derived: character count of cleaned text (NULL-safe)
        COALESCE(LENGTH(TRIM(message_text)), 0)     AS message_length,

        -- ── Media ────────────────────────────────────────────────────────
        COALESCE(has_media, FALSE)                  AS has_media,
        media_type,

        -- Derived: TRUE when an image was actually downloaded to disk
        CASE
            WHEN image_path IS NOT NULL
             AND image_path <> ''
            THEN TRUE
            ELSE FALSE
        END                                         AS has_image,

        image_path,

        -- ── Engagement metrics ────────────────────────────────────────────
        COALESCE(views,    0)::INTEGER              AS views,
        COALESCE(forwards, 0)::INTEGER              AS forwards,

        -- ── Pipeline metadata ─────────────────────────────────────────────
        scraped_at,
        loaded_at

    FROM source

    WHERE
        -- Hard invalids: cannot build any dimension or fact without these
        message_id   IS NOT NULL
        AND channel_name IS NOT NULL
        AND channel_name <> ''

        -- Business rule: reject messages dated in the future
        -- (custom test assert_no_future_messages.sql enforces this too)
        AND message_date <= NOW()
)

SELECT * FROM cleaned
