-- migrate:up

-- =============================================================================
-- MORE QIITA SAMPLE TYPE TERMS: cloacal swab, honey, in vitro gut model,
-- intestine aspirate, intestine swab, stomach content, whole organism
-- =============================================================================
--
-- Widens the internally-governed Qiita Sample Type vocabulary and stamps the
-- terminology's version with the date its content changed.

-- No ON CONFLICT clause: a term_id that already exists aborts the migration, so
-- the down migration deletes only rows this one inserted.
INSERT INTO qiita.terminology_term (terminology_idx, term_id, label, alternate_label)
SELECT t.idx, v.term_id, v.label, NULL
  FROM qiita.terminology t,
       (VALUES
           ('cloacal_swab',       'cloacal swab'),
           ('honey',              'honey'),
           ('in_vitro_gut_model', 'in vitro gut model'),
           ('intestine_aspirate', 'intestine aspirate'),
           ('intestine_swab',     'intestine swab'),
           ('stomach_content',    'stomach content'),
           ('whole_organism',     'whole organism')
       ) AS v(term_id, label)
 WHERE t.name = 'Qiita Sample Type';

-- Move the version only from the value the down migration restores, so a
-- rollback can never write a version this vocabulary did not hold.
DO $$
DECLARE
    updated_count integer;
BEGIN
    UPDATE qiita.terminology
       SET version = '2026-12-26', loaded_at = NOW()
     WHERE name = 'Qiita Sample Type' AND version = '2026-12-18';
    GET DIAGNOSTICS updated_count = ROW_COUNT;
    IF updated_count <> 1 THEN
        RAISE EXCEPTION 'Qiita Sample Type terminology is not at version 2026-12-18';
    END IF;
END
$$;


-- migrate:down

-- The term DELETE aborts the rollback if any metadata row holds one of these
-- terms (the reference is ON DELETE RESTRICT); clear those rows manually first.
DELETE FROM qiita.terminology_term
 WHERE terminology_idx = (
     SELECT idx FROM qiita.terminology WHERE name = 'Qiita Sample Type'
 )
   AND term_id IN (
       'cloacal_swab', 'honey', 'in_vitro_gut_model', 'intestine_aspirate',
       'intestine_swab', 'stomach_content', 'whole_organism'
   );

-- The previous loaded_at is not stored, so the rollback sets it to the current
-- time, which is when this terminology's content last changed.
UPDATE qiita.terminology
   SET version = '2026-12-18', loaded_at = NOW()
 WHERE name = 'Qiita Sample Type';
