-- migrate:up

-- =============================================================================
-- HOST CONTIG FLAG: by sequence, and over masked regions
-- =============================================================================
-- A flag could name its contig only by the member's accession or feature_idx. A
-- reference loaded before reference_membership.accession existed has no accession,
-- so a curator who knows a contig by its FASTA header cannot find it. A flag made
-- from the contig's own sequence names the member by its canonical hash instead,
-- and records the header the curator read it under (`contig_name`).
--
-- Such a flag can also mask part of its contig rather than leave the contig out:
-- a contig that is host sequence apart from an integrated or misassembled stretch
-- of a virus keeps its host sequence, with the stretch replaced by Ns. The
-- intervals are counted on the strand the curator's FASTA holds, which the flag
-- records as the md5 of that sequence (`oriented_sequence_hash`) with its length;
-- qiita_compute_orchestrator.jobs.reference_mask says how they are placed on the
-- stored bytes.
--
-- `contig_name` is a column of its own, not the member's `accession`: a member
-- loaded before accessions were stored has none, and the header the curator read
-- is all that names the contig. Its length bound is
-- qiita_common.models.host_contig_flag.ContigAccession's.
ALTER TABLE qiita.host_contig_flag
    ADD COLUMN contig_name            TEXT,
    ADD COLUMN oriented_sequence_hash UUID,
    ADD COLUMN sequence_length_bp     BIGINT,
    ADD CONSTRAINT host_contig_flag_contig_name_len
        CHECK (char_length(contig_name) BETWEEN 1 AND 1000),
    -- Only a flag made by sequence sets them, and it sets all three.
    ADD CONSTRAINT host_contig_flag_by_sequence_consistent
        CHECK ((contig_name IS NULL) = (oriented_sequence_hash IS NULL)
               AND (oriented_sequence_hash IS NULL) = (sequence_length_bp IS NULL)),
    ADD CONSTRAINT host_contig_flag_sequence_length_positive
        CHECK (sequence_length_bp > 0),
    -- The target of the mask intervals' composite foreign key, which holds each
    -- interval inside the length its flag recorded.
    ADD CONSTRAINT host_contig_flag_idx_length_unique
        UNIQUE (host_contig_flag_idx, sequence_length_bp);

COMMENT ON TABLE qiita.host_contig_flag IS
    'One flag event: a contig of a host reference curated as not-host (a contaminant). '
    'Scoped to one reference (the composite FK names a member), unlike the global '
    'reference_exclusion. Changes nothing already built: host-reference-derive reads the '
    'flags to build a new host reference that leaves each flagged contig out, or holds '
    'a copy masked over its host_contig_flag_mask_interval rows. Unflag is a soft '
    'delete; a flag is active while unflagged_at IS NULL.';
COMMENT ON COLUMN qiita.host_contig_flag.contig_name IS
    'The FASTA header the curator flagged the contig under, when it was flagged by '
    'sequence. NULL for a flag made by accession or feature_idx.';
COMMENT ON COLUMN qiita.host_contig_flag.oriented_sequence_hash IS
    'md5 of the upper-cased contig as the curator''s FASTA holds it, as a UUID: the '
    'strand its mask intervals are counted on. Set with sequence_length_bp.';

-- A flag with interval rows masks those regions and keeps its contig; a flag with
-- none leaves the contig out. Intervals are 0-based and half-open, as in BED. The
-- composite foreign key requires the flag to have recorded a length (only a flag
-- made by sequence does), the CHECK holds each interval inside it, and the
-- exclusion constraint refuses two of a flag's intervals that overlap (the masking
-- assembles a contig from the stretches between its intervals). The request model
-- also refuses intervals covering the whole contig.
CREATE TABLE qiita.host_contig_flag_mask_interval (
    host_contig_flag_idx BIGINT NOT NULL,
    sequence_length_bp   BIGINT NOT NULL,
    start_bp             BIGINT NOT NULL,
    stop_bp              BIGINT NOT NULL,
    PRIMARY KEY (host_contig_flag_idx, start_bp),
    CONSTRAINT host_contig_flag_mask_interval_flag
        FOREIGN KEY (host_contig_flag_idx, sequence_length_bp)
        REFERENCES qiita.host_contig_flag (host_contig_flag_idx, sequence_length_bp)
        ON DELETE RESTRICT,
    CONSTRAINT host_contig_flag_mask_interval_bounds
        CHECK (start_bp >= 0 AND stop_bp > start_bp AND stop_bp <= sequence_length_bp),
    -- The btree_gist extension, which an earlier migration installs, provides the
    -- bigint equality operator class.
    CONSTRAINT host_contig_flag_mask_interval_no_overlap
        EXCLUDE USING gist (
            host_contig_flag_idx WITH =, int8range(start_bp, stop_bp) WITH &&
        )
);

COMMENT ON TABLE qiita.host_contig_flag_mask_interval IS
    'A region of a flagged contig that host-reference-derive replaces with Ns, '
    '0-based half-open on the strand oriented_sequence_hash names. A flag with no '
    'interval leaves its contig out instead.';

-- migrate:down

-- Dropping the intervals would turn every active masking flag into one that leaves
-- its contig out, and the next derivation would drop host sequence. Unflag them
-- first.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM qiita.host_contig_flag_mask_interval i
               JOIN qiita.host_contig_flag f USING (host_contig_flag_idx)
               WHERE f.unflagged_at IS NULL) THEN
        RAISE EXCEPTION 'active host contig flags mask regions of their contigs; unflag them before rolling this migration back';
    END IF;
END
$$;

-- The table comment before this migration.
COMMENT ON TABLE qiita.host_contig_flag IS
    'One flag event: a contig of a host reference curated as not-host (a contaminant). '
    'Scoped to one reference (the composite FK holds it to a member), unlike the global '
    'reference_exclusion. Changes nothing already built: host-reference-derive reads '
    'the active flags to build a new host reference without them. Unflag is a soft '
    'delete; a flag is active while unflagged_at IS NULL.';

DROP TABLE IF EXISTS qiita.host_contig_flag_mask_interval;
ALTER TABLE qiita.host_contig_flag
    DROP CONSTRAINT IF EXISTS host_contig_flag_idx_length_unique,
    DROP CONSTRAINT IF EXISTS host_contig_flag_sequence_length_positive,
    DROP CONSTRAINT IF EXISTS host_contig_flag_by_sequence_consistent,
    DROP CONSTRAINT IF EXISTS host_contig_flag_contig_name_len,
    DROP COLUMN IF EXISTS sequence_length_bp,
    DROP COLUMN IF EXISTS oriented_sequence_hash,
    DROP COLUMN IF EXISTS contig_name;
