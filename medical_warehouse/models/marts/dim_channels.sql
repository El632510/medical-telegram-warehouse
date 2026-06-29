-- =============================================================================
-- models/marts/dim_channels.sql
-- Task 2 — Dimension Table: Channels
-- 10 Academy Week 8 | Kara Solutions
--
-- FIELDS (exact spec from challenge document)
-- -------------------------------------------
--   channel_key     surrogate primary key (MD5 hash of channel_name)
--   channel_name    Telegram channel username
--   channel_type    Pharmaceutical | Cosmetics | Medical
--   first_post_date earliest scraped message timestamp
--   last_post_date  most recent scraped message timestamp
--   total_posts     count of all scraped messages
--   avg_views       mean view count across all messages
-- =============================================================================

WITH message_stats AS (
    SELECT
        channel_name,
        MIN(message_date)               AS first_post_date,
        MAX(message_date)               AS last_post_date,
        COUNT(*)                        AS total_posts,
        ROUND(AVG(views)::NUMERIC, 2)   AS avg_views
    FROM {{ ref('stg_telegram_messages') }}
    GROUP BY channel_name
),

channel_types AS (
    SELECT
        channel_name,
        CASE channel_name
            WHEN 'tikvahpharma'      THEN 'Pharmaceutical'
            WHEN 'CheMed123'         THEN 'Medical'
            WHEN 'lobelia4cosmetics' THEN 'Cosmetics'
            ELSE 'Medical'
        END AS channel_type
    FROM message_stats
),

-- Join stats and types into a single CTE before calling generate_surrogate_key.
-- This gives the macro ONE unambiguous column named channel_name to hash,
-- eliminating the "column reference is ambiguous" error caused by channel_name
-- existing in BOTH message_stats and channel_types when joined inline.
combined AS (
    SELECT
        ms.channel_name,
        ct.channel_type,
        ms.first_post_date,
        ms.last_post_date,
        ms.total_posts,
        ms.avg_views
    FROM message_stats  ms
    JOIN channel_types  ct ON ms.channel_name = ct.channel_name
)

SELECT
    -- generate_surrogate_key references channel_name from the combined CTE only.
    -- No join is active here so the column is unambiguous.
    {{ dbt_utils.generate_surrogate_key(['channel_name']) }} AS channel_key,

    channel_name,
    channel_type,
    first_post_date,
    last_post_date,
    total_posts,
    avg_views

FROM combined
ORDER BY channel_name
