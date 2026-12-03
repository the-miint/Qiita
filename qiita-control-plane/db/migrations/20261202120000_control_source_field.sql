-- migrate:up

-- =============================================================================
-- CONTROL_SOURCE: WHICH PRE-FLIGHT INPUT SAMPLE A CREATED CONTROL WAS MADE FOR
-- =============================================================================
--
-- A control biosample created from a pre-flight carries the SHA-256 of the
-- uploaded pre-flight and the input sample's locator, so it can be traced back
-- to its input sample even if the pre-flight never recorded the sample's new
-- biosample_export_entity_id due to a failure in the recording process.
-- created_by_idx = 1 names the seeded system principal (SYSTEM_PRINCIPAL_IDX).
INSERT INTO qiita.biosample_global_field
    (internal_name, display_name, description, data_type, default_tier, required,
     created_by_idx)
VALUES
    ('control_source', 'control source',
     'The pre-flight (by SHA-256 of its uploaded bytes) and the input sample (by kl-run-preflight''s locator) that this control biosample was created for.',
     'text', 'admin', false, 1);


-- migrate:down

-- The DELETE aborts the rollback if a study field, metadata row, field
-- exception, or checklist row already links the field (every inbound reference
-- is ON DELETE RESTRICT); clear those rows manually before rolling back.
DELETE FROM qiita.biosample_global_field
 WHERE internal_name = 'control_source';
