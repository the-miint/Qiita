-- migrate:up

-- =============================================================================
-- CONTROL_SOURCE: WHICH PRE-FLIGHT INPUT SAMPLE A CREATED CONTROL WAS MADE FOR
-- =============================================================================
--
-- A control biosample created from a pre-flight carries the SHA-256 of the
-- uploaded pre-flight and the input sample's locator, so it can be traced back
-- to its input sample even if the pre-flight never recorded it due to a failure
-- in the recording process. It is readable at the admin tier only. ON CONFLICT
-- absorbs a re-run; a foreign row already holding this internal_name is left as is.
INSERT INTO qiita.biosample_global_field
    (internal_name, display_name, description, data_type, default_tier, required,
     created_by_idx)
VALUES
    ('control_source', 'control source',
     'The pre-flight (by SHA-256 of its uploaded bytes) and input sample (by locator) this control biosample was created for.',
     'text', 'admin', false, 1)
ON CONFLICT (internal_name) DO NOTHING;


-- migrate:down

-- The DELETE aborts the rollback if a study field, metadata row, field
-- exception, or checklist row already links the field (every inbound reference
-- is ON DELETE RESTRICT); clear those rows manually before rolling back.
DELETE FROM qiita.biosample_global_field
 WHERE internal_name = 'control_source';
