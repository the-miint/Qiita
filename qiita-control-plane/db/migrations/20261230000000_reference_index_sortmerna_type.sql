-- migrate:up

-- Admit a SortMeRNA index (`sortmerna`) in the reference_index.index_type allow-list.
-- index_type is plain TEXT + CHECK, so a new type is a CHECK migration; its Python
-- twin is INDEX_TYPE_SORTMERNA in qiita_common.models.
--
-- A SortMeRNA index is a whole-reference index (shard_id NULL) built by the
-- `build_sortmerna_index` native job. State stays 'active' like every type but krepp
-- (reference_index_lifecycle_is_krepp).
ALTER TABLE qiita.reference_index
    DROP CONSTRAINT IF EXISTS reference_index_index_type_check;
ALTER TABLE qiita.reference_index
    ADD CONSTRAINT reference_index_index_type_check
    CHECK (index_type IN (
        'rype', 'minimap2', 'bowtie2', 'rype_router', 'krepp', 'sylph', 'sortmerna'
    ));

-- Its fs_path is relative to the orchestrator's PATH_DERIVED and names a sealed folder
-- jobs read through the node cache (qiita_common.models.NODE_CACHED_INDEX_TYPES).
ALTER TABLE qiita.reference_index
    ADD CONSTRAINT reference_index_sortmerna_path_is_relative
    CHECK (index_type <> 'sortmerna' OR fs_path NOT LIKE '/%');

-- migrate:down

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM qiita.reference_index WHERE index_type = 'sortmerna') THEN
        RAISE EXCEPTION 'reference_index_sortmerna_type down: qiita.reference_index holds '
            'sortmerna rows; remove them first, or the restored CHECK rejects them';
    END IF;
END
$$;

ALTER TABLE qiita.reference_index
    DROP CONSTRAINT IF EXISTS reference_index_sortmerna_path_is_relative;
ALTER TABLE qiita.reference_index
    DROP CONSTRAINT IF EXISTS reference_index_index_type_check;
ALTER TABLE qiita.reference_index
    ADD CONSTRAINT reference_index_index_type_check
    CHECK (index_type IN ('rype', 'minimap2', 'bowtie2', 'rype_router', 'krepp', 'sylph'));
