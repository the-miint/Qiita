-- migrate:up

-- =============================================================================
-- DELETE THE STUDIES THAT FAILED ENA IMPORTS LEFT EMPTY
-- =============================================================================
--
-- A first ENA import used to commit the study it created before registering
-- anything into it, so an item that then failed left an empty study behind,
-- recorded as import-created (`qiita.ena_import_batch_item.study_created`) and
-- public. A first import now creates and registers its study in one
-- transaction (`ena_import.batch._process_one_study`), so a failure leaves
-- nothing. This migration deletes the studies left before that.
--
-- The view below is the one definition of such a study; the up step deletes
-- what it lists, and the runbook (docs/runbooks/ena-import.md) and deploy
-- checklist read it. A study is listed when an import created it, nothing was
-- put in it, and no import of it is still running:
--   * no biosample_to_study or prep_sample_to_study row, live or retired (a
--     retired link is the study's record of a biosample or prep_sample it held);
--   * no work_ticket, study tag or child study, which only a person adds;
--   * every import item naming it, by study_idx or by either accession, has
--     failed. A re-import resolves the study by accession and writes study_idx
--     on its item only once registered, on this build and the one being
--     replaced, so the accession is all that names it until then. An item
--     still running may yet fill the study, so it is left for the
--     post-restart re-run of this block.
--
-- What a failed first import did write goes with the study: its QS handle
-- (exported_entity), its study_access grants, and its study-local fields,
-- which registration mints before the first run. A field holding values or
-- exceptions RESTRICTs the delete and fails the migration loudly; with no
-- biosample or prep_sample linked, none can. The import items that named the study keep their
-- state and reason, lose the study_idx, and say why in the reason, so a
-- re-import of the accession creates a study afresh. An item that started
-- after the view was read is left alone. One that names the study by
-- study_idx holds a RESTRICT FK, which then fails the migration loudly rather
-- than letting it run against a deleted study; a re-import that resolved it by
-- accession holds none, and fails itself instead of writing into it.
--
-- exported_entity said no path hard-deletes a handle. These QS handles are
-- the exception, and its table comment is restated to say so.
--
-- The view does not read default_tier, so the deletion is the same whether
-- the migration that made import-created studies public has run or not.
CREATE OR REPLACE VIEW qiita.empty_ena_imported_study AS
SELECT s.idx AS study_idx, s.bioproject_accession, e.export_entity_id
  FROM qiita.study s
  LEFT JOIN qiita.exported_entity e ON e.study_idx = s.idx
 WHERE EXISTS (SELECT 1 FROM qiita.ena_import_batch_item i
                WHERE i.study_idx = s.idx AND i.study_created)
   AND NOT EXISTS (SELECT 1 FROM qiita.ena_import_batch_item i
                    WHERE i.study_idx = s.idx AND i.state <> 'failed')
   AND NOT EXISTS (SELECT 1 FROM qiita.ena_import_batch_item i
                    WHERE i.ena_study_accession IN (s.bioproject_accession, s.ena_study_accession)
                      AND i.state <> 'failed')
   AND NOT EXISTS (SELECT 1 FROM qiita.biosample_to_study l WHERE l.study_idx = s.idx)
   AND NOT EXISTS (SELECT 1 FROM qiita.prep_sample_to_study l WHERE l.study_idx = s.idx)
   AND NOT EXISTS (SELECT 1 FROM qiita.work_ticket t WHERE t.study_idx = s.idx)
   AND NOT EXISTS (SELECT 1 FROM qiita.study_tag_to_study t WHERE t.study_idx = s.idx)
   AND NOT EXISTS (SELECT 1 FROM qiita.study c WHERE c.parent_study_idx = s.idx);

DO $$
DECLARE
    doomed BIGINT[];
BEGIN
    SELECT coalesce(array_agg(study_idx), '{}') INTO doomed
      FROM qiita.empty_ena_imported_study;

    UPDATE qiita.ena_import_batch_item
       SET study_idx = NULL,
           study_created = false,
           failure_reason = concat_ws('; ', failure_reason,
                                      'the empty study it named was deleted later')
     WHERE study_idx = ANY (doomed) AND state = 'failed';
    DELETE FROM qiita.study_access WHERE study_idx = ANY (doomed);
    DELETE FROM qiita.biosample_study_field WHERE study_idx = ANY (doomed);
    DELETE FROM qiita.prep_sample_study_field WHERE study_idx = ANY (doomed);
    DELETE FROM qiita.exported_entity WHERE study_idx = ANY (doomed);
    DELETE FROM qiita.study WHERE idx = ANY (doomed);
END
$$;

COMMENT ON TABLE qiita.exported_entity IS
    'Public handle (export_entity_id, ''QS<n>'' for a study and ''QB<n>'' for a '
    'biosample, <n> being this table''s own idx) for one curated entity, so nothing '
    'that crosses the Qiita boundary has to carry an internal *_idx. An entity '
    'qualifies here when it has a standalone single-column identity, no hard-delete '
    'path, its own lifecycle columns, and no dependency on an external accession '
    'existing first. Carries no retirement columns: a handle is permanent and its '
    'entity''s retirement is read from the entity. The one exception: the QS handles '
    'of studies that a failed ENA import left empty have been deleted with them.';

-- migrate:down

-- A deleted study cannot be restored: its rows are gone, and a new one would
-- get a new idx and QS handle. Only the view and the table comment go back.
DROP VIEW qiita.empty_ena_imported_study;
COMMENT ON TABLE qiita.exported_entity IS
    'Public handle (export_entity_id, ''QS<n>'' for a study and ''QB<n>'' for a '
    'biosample, <n> being this table''s own idx) for one curated entity, so nothing '
    'that crosses the Qiita boundary has to carry an internal *_idx. An entity '
    'qualifies here when it has a standalone single-column identity, no hard-delete '
    'path, its own lifecycle columns, and no dependency on an external accession '
    'existing first. Carries no retirement columns: a handle is permanent and its '
    'entity''s retirement is read from the entity.';
