-- migrate:up

-- Admit a sylph `.syldb` (`sylph`) in the reference_index.index_type allow-list.
-- index_type is plain TEXT + CHECK, so a new type is a CHECK migration only; its
-- Python twin is INDEX_TYPE_SYLPH in qiita_common.models.
--
-- A sylph database is a whole-reference index (shard_id NULL) built by the
-- `build_sylph_index` native job and read by assembly-free taxonomic profiling.
-- Its fs_path is a host path, so state stays 'active' like every type but krepp
-- (reference_index_lifecycle_is_krepp).
--
-- The CHECK was last redefined by 20261123000000_krepp_index_lifecycle.
ALTER TABLE qiita.reference_index
    DROP CONSTRAINT IF EXISTS reference_index_index_type_check;
ALTER TABLE qiita.reference_index
    ADD CONSTRAINT reference_index_index_type_check
    CHECK (index_type IN ('rype', 'minimap2', 'bowtie2', 'rype_router', 'krepp', 'sylph'));

-- migrate:down

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM qiita.reference_index WHERE index_type = 'sylph') THEN
        RAISE EXCEPTION 'reference_index_sylph_type down: qiita.reference_index holds sylph rows; '
            'remove them first, or the restored CHECK rejects them';
    END IF;
END
$$;

ALTER TABLE qiita.reference_index
    DROP CONSTRAINT IF EXISTS reference_index_index_type_check;
ALTER TABLE qiita.reference_index
    ADD CONSTRAINT reference_index_index_type_check
    CHECK (index_type IN ('rype', 'minimap2', 'bowtie2', 'rype_router', 'krepp'));
