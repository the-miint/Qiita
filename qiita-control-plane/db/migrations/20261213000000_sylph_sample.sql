-- migrate:up
-- =============================================================================
-- SYLPH SAMPLE (per-(processing, prep_sample) completion gate)
-- =============================================================================
-- The completion gate for sylph profiling, the twin of qiita.assembly_sample and
-- qiita.amplicon_sample. Without it the only record of which prep_samples a sylph run
-- profiled is the lake's `sylph_profile` table, which cannot say "this prep_sample was
-- profiled and sylph reported no genome".
--
-- Keyed on the RUN identity (qiita.processing): processing_idx is the
-- canonical-params hash that `sylph_profile` rows are stamped with, so the gate and
-- the data it gates share one key. A sylph ticket covers one prep_sample:
--
--   'pending'   materialized by the runner when it mints the run's processing_idx,
--               before the step loop.
--   'completed' written by the terminal `finalize-sylph-sample` action, after
--               register-files loaded the prep_sample's rows.
--   'no_data'   written by the runner when the job raises StepNoData: the mask
--               passed no read for the prep_sample, or sylph reported no genome.
--
-- A failed ticket leaves its row 'pending'; a re-run under the same params resolves
-- to the same processing_idx and closes it.
--
-- `state` is TEXT + CHECK, not an ENUM: the gate has no wire surface of its own
-- (the TEXT/CHECK carve-out in CLAUDE.md), as for qiita.amplicon_sample.
CREATE TABLE qiita.sylph_sample (
    -- RESTRICT for the reason on qiita.assembly_sample.processing_idx: one
    -- processing row is shared by every prep_sample profiled under the same params.
    processing_idx   BIGINT NOT NULL
        REFERENCES qiita.processing(processing_idx) ON DELETE RESTRICT,
    prep_sample_idx  BIGINT NOT NULL REFERENCES qiita.prep_sample(idx) ON DELETE RESTRICT,
    state            TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'completed', 'no_data')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (processing_idx, prep_sample_idx)
);

COMMENT ON TABLE qiita.sylph_sample IS
    'Per-(processing_idx, prep_sample) completion gate for sylph profiling. '
    'Materialized ''pending'' when the runner mints the run identity, then written '
    '''completed'' by the terminal finalize-sylph-sample action or ''no_data'' by the '
    'runner when the profile found nothing. Twin of qiita.amplicon_sample.';

-- Read by prep_sample; the PRIMARY KEY leads with processing_idx.
CREATE INDEX sylph_sample_prep_sample_idx ON qiita.sylph_sample (prep_sample_idx);

CREATE TRIGGER sylph_sample_set_updated_at
    BEFORE UPDATE ON qiita.sylph_sample
    FOR EACH ROW EXECUTE FUNCTION qiita.set_updated_at();

-- migrate:down
DROP TABLE IF EXISTS qiita.sylph_sample;
