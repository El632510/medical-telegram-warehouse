-- =============================================================================
-- models/marts/fct_image_detections.sql
-- Task 3 — YOLO Object Detection Enrichment
-- 10 Academy Week 8 | Kara Solutions
--
-- This model is populated in Task 3 (YOLO enrichment).
-- It is defined here as a placeholder so the dbt project compiles cleanly
-- and the file exists at the path listed in the challenge spec.
--
-- Task 3 will replace this body with a full implementation that:
--   - Loads YOLO detection results from the CSV output of src/yolo_detect.py
--   - Joins to fct_messages on message_id
--   - Provides: message_id, channel_key, date_key,
--               detected_class, confidence_score, image_category
--
-- FIELDS (from challenge spec — Task 3):
--   message_id        FK to fct_messages
--   channel_key       FK to dim_channels
--   date_key          FK to dim_dates
--   detected_class    YOLO class label (e.g. 'bottle', 'person')
--   confidence_score  Detection confidence 0.0–1.0
--   image_category    'promotional' | 'product_display' | 'lifestyle' | 'other'
-- =============================================================================

-- Placeholder: returns no rows until Task 3 populates the YOLO results table.
-- Replace this entire SELECT with the Task 3 implementation.
SELECT
    NULL::BIGINT    AS message_id,
    NULL::TEXT      AS channel_key,
    NULL::INTEGER   AS date_key,
    NULL::TEXT      AS detected_class,
    NULL::FLOAT     AS confidence_score,
    NULL::TEXT      AS image_category
WHERE FALSE  -- ensures zero rows; model compiles and runs cleanly
