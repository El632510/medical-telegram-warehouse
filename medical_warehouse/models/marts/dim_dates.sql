-- =============================================================================
-- models/marts/dim_dates.sql
-- Task 2 — Dimension Table: Dates
-- 10 Academy Week 8 | Kara Solutions
--
-- FIELDS (exact spec from challenge document)
-- -------------------------------------------
--   date_key       INTEGER primary key  (YYYYMMDD format)
--   full_date      DATE
--   day_of_week    1 (Monday) … 7 (Sunday)   ISO standard
--   day_name       'Monday' … 'Sunday'
--   week_of_year   1 … 53
--   month          1 … 12
--   month_name     'January' … 'December'
--   quarter        1 … 4
--   year           e.g. 2026
--   is_weekend     TRUE for Saturday and Sunday
--
-- DESIGN NOTES
-- ------------
-- Built from the distinct dates that actually appear in the staging data,
-- not a pre-generated calendar spine.  This keeps the table small and
-- ensures every date key has matching facts.
-- date_key uses the integer YYYYMMDD format which is sortable and readable
-- and avoids any timezone ambiguity in FK joins from fct_messages.
-- =============================================================================

WITH distinct_dates AS (
    -- Every unique calendar day present in the staged messages
    SELECT DISTINCT message_date_day AS full_date
    FROM {{ ref('stg_telegram_messages') }}
    WHERE message_date_day IS NOT NULL
)

SELECT
    -- Surrogate key: YYYYMMDD integer  (e.g. 20260628)
    TO_CHAR(full_date, 'YYYYMMDD')::INTEGER     AS date_key,

    full_date,

    -- Day of week: 1 = Monday … 7 = Sunday  (ISO 8601)
    EXTRACT(ISODOW FROM full_date)::INTEGER      AS day_of_week,

    -- Day name
    TO_CHAR(full_date, 'Day')                   AS day_name,

    -- Week of year (ISO)
    EXTRACT(WEEK FROM full_date)::INTEGER        AS week_of_year,

    -- Month number
    EXTRACT(MONTH FROM full_date)::INTEGER       AS month,

    -- Month name
    TO_CHAR(full_date, 'Month')                 AS month_name,

    -- Quarter
    EXTRACT(QUARTER FROM full_date)::INTEGER     AS quarter,

    -- Year
    EXTRACT(YEAR FROM full_date)::INTEGER        AS year,

    -- Weekend flag
    CASE
        WHEN EXTRACT(ISODOW FROM full_date) IN (6, 7) THEN TRUE
        ELSE FALSE
    END                                          AS is_weekend

FROM distinct_dates
ORDER BY full_date
