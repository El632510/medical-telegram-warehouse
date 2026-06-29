-- =============================================================================
-- tests/assert_positive_views.sql
-- Task 2 — Custom Data Test
-- 10 Academy Week 8 | Kara Solutions
--
-- RULE: View counts must never be negative.
--
-- FIX: fct_messages does not contain channel_name (it uses channel_key FK).
-- We join back to dim_channels to surface channel_name in failure output,
-- making it easy to identify which channel produced bad data.
--
-- Test PASSES if this query returns 0 rows.
-- Test FAILS  if this query returns 1 or more rows.
-- =============================================================================

SELECT
    f.message_id,
    d.channel_name,
    f.date_key,
    f.views AS invalid_view_count
FROM {{ ref('fct_messages') }}      f
JOIN {{ ref('dim_channels') }}      d ON f.channel_key = d.channel_key
WHERE f.views < 0
ORDER BY f.views ASC
