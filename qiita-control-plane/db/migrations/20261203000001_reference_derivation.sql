-- migrate:up

-- =============================================================================
-- REFERENCE DERIVATION (a reference built from another, and what it left out)
-- =============================================================================
-- A derived reference copies a source reference's membership and taxonomy minus
-- a set of features, then builds its own indexes. One row per derived reference
-- names its source and how it was derived; the junction below snapshots the exact
-- flags it excluded, so later flags or unflags on the source never change what an
-- already-built reference claims to exclude.
--
-- Both references are RESTRICTed: a source cannot be deleted out from under the
-- references derived from it, and a snapshotted flag cannot be hard-deleted (an
-- unflag is a soft delete on qiita.host_contig_flag).
--
-- `method` is TEXT + CHECK with no Python StrEnum twin requiring parity: one value
-- today, widened by a new migration when a second derivation exists.
CREATE TABLE qiita.reference_derivation (
    reference_idx        BIGINT PRIMARY KEY
                         REFERENCES qiita.reference (reference_idx) ON DELETE RESTRICT,
    source_reference_idx BIGINT NOT NULL
                         REFERENCES qiita.reference (reference_idx) ON DELETE RESTRICT,
    method               TEXT        NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT reference_derivation_method_check
        CHECK (method IN ('host_contig_exclusion')),
    CONSTRAINT reference_derivation_not_self
        CHECK (reference_idx <> source_reference_idx)
);

CREATE INDEX reference_derivation_source_idx
    ON qiita.reference_derivation (source_reference_idx);

CREATE TABLE qiita.reference_derivation_to_host_contig_flag (
    reference_idx        BIGINT NOT NULL
                         REFERENCES qiita.reference_derivation (reference_idx) ON DELETE RESTRICT,
    host_contig_flag_idx BIGINT NOT NULL
                         REFERENCES qiita.host_contig_flag (host_contig_flag_idx) ON DELETE RESTRICT,
    PRIMARY KEY (reference_idx, host_contig_flag_idx)
);

CREATE INDEX reference_derivation_to_host_contig_flag_flag_idx
    ON qiita.reference_derivation_to_host_contig_flag (host_contig_flag_idx);

COMMENT ON TABLE qiita.reference_derivation IS
    'One row per reference built from another: its source and method. The exact '
    'excluded flags are snapshotted in reference_derivation_to_host_contig_flag.';
COMMENT ON TABLE qiita.reference_derivation_to_host_contig_flag IS
    'The host_contig_flag rows a derived reference excluded, fixed at derivation '
    'time so later flag changes on the source never alter what it claims to exclude.';

-- migrate:down

DROP TABLE IF EXISTS qiita.reference_derivation_to_host_contig_flag;
DROP TABLE IF EXISTS qiita.reference_derivation;
