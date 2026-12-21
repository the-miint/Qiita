-- migrate:up

-- DELETE /study/{study_idx} deletes a study, the biosamples linked only to it,
-- and the QS and QB handles of both (actions/study.py). The table comment said
-- no path hard-deletes a handle; it is restated to name this path too. No row
-- or constraint changes.
COMMENT ON TABLE qiita.exported_entity IS
    'Public handle (export_entity_id, ''QS<n>'' for a study and ''QB<n>'' for a '
    'biosample, <n> being this table''s own idx) for one curated entity, so nothing '
    'that crosses the Qiita boundary has to carry an internal *_idx. An entity '
    'qualifies here when it has a standalone single-column identity, its own '
    'lifecycle columns, and no dependency on an external accession existing first. '
    'Carries no retirement columns: an entity''s retirement is read from the entity. '
    'A handle is deleted with its entity on two paths only: the QS handles of '
    'studies that a failed ENA import left empty, deleted by migration, and the '
    'study delete (DELETE /study/{study_idx}), which deletes the study''s QS handle '
    'and the QB handles of its biosamples. The identity never mints a deleted '
    'handle again.';

-- migrate:down

COMMENT ON TABLE qiita.exported_entity IS
    'Public handle (export_entity_id, ''QS<n>'' for a study and ''QB<n>'' for a '
    'biosample, <n> being this table''s own idx) for one curated entity, so nothing '
    'that crosses the Qiita boundary has to carry an internal *_idx. An entity '
    'qualifies here when it has a standalone single-column identity, no hard-delete '
    'path, its own lifecycle columns, and no dependency on an external accession '
    'existing first. Carries no retirement columns: a handle is permanent and its '
    'entity''s retirement is read from the entity. The one exception: the QS handles '
    'of studies that a failed ENA import left empty have been deleted with them.';
