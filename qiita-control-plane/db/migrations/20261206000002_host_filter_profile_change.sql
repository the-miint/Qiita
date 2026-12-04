-- migrate:up

-- =============================================================================
-- HOST FILTER PROFILE CHANGE (append-only audit of profile repoints)
-- =============================================================================
-- A host-DB rebuild repoints a qiita.host_filter_profile row at a new reference
-- build, which changes the mask identity every later submission mints. This
-- table records each repoint: what the row pointed at before and after, who
-- changed it, and why. It is written in the same transaction as the UPDATE.
--
-- The previous_* columns are stored rather than read from the prior change row
-- because the live profile rows were seeded by SQL, so a profile's first change
-- has no earlier row to read them from. The CHECK refuses a row that changes
-- nothing; a no-op repoint writes no history. The reason bound matches
-- qiita_common.auth_constants.MAX_REASON_LENGTH.
CREATE TABLE qiita.host_filter_profile_change (
    host_filter_profile_change_idx  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    host_filter_profile_idx         BIGINT      NOT NULL
                                    REFERENCES qiita.host_filter_profile (idx) ON DELETE RESTRICT,
    previous_rype_reference_idx     BIGINT      NOT NULL
                                    REFERENCES qiita.reference (reference_idx) ON DELETE RESTRICT,
    previous_minimap2_reference_idx BIGINT
                                    REFERENCES qiita.reference (reference_idx) ON DELETE RESTRICT,
    rype_reference_idx              BIGINT      NOT NULL
                                    REFERENCES qiita.reference (reference_idx) ON DELETE RESTRICT,
    minimap2_reference_idx          BIGINT
                                    REFERENCES qiita.reference (reference_idx) ON DELETE RESTRICT,
    reason                          TEXT        NOT NULL,
    changed_by_idx                  BIGINT      NOT NULL
                                    REFERENCES qiita.principal (idx) ON DELETE RESTRICT,
    changed_at                      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT host_filter_profile_change_reason_len
        CHECK (char_length(reason) BETWEEN 1 AND 2000),
    CONSTRAINT host_filter_profile_change_changes_something
        CHECK ((previous_rype_reference_idx, previous_minimap2_reference_idx)
               IS DISTINCT FROM (rype_reference_idx, minimap2_reference_idx))
);

CREATE INDEX host_filter_profile_change_profile_idx
    ON qiita.host_filter_profile_change (host_filter_profile_idx, host_filter_profile_change_idx);

COMMENT ON TABLE qiita.host_filter_profile_change IS
    'Append-only audit of host_filter_profile repoints (before/after reference idxs, '
    'who, why), written in the repoint''s transaction. A repoint changes the mask '
    'identity of every later submission.';

-- migrate:down

DROP TABLE IF EXISTS qiita.host_filter_profile_change;
