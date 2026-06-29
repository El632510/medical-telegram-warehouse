-- =============================================================================
-- tests/assert_no_future_messages.sql
-- Task 2 — Custom Data Test
-- 10 Academy Week 8 | Kara Solutions
--
-- RULE: No message should have a date in the future.
--       A future-dated message indicates a timezone error, a loader bug,
--       or malformed data in the raw source.
--
-- HOW dbt TESTS WORK
-- ------------------
-- dbt runs this query and checks the row count.
-- Test PASSES if this query returns 0 rows.
-- Test FAILS  if this query returns 1 or more rows.
-- =============================================================================

SELECT
    message_id,
    channel_name,
    message_date,
    NOW()                           AS current_timestamp_utc,
    message_date - NOW()            AS how_far_in_future
FROM {{ ref('stg_telegram_messages') }}
WHERE message_date > NOW()
ORDER BY message_date DESC
