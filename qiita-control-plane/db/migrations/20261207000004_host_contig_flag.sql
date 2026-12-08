-- migrate:up

-- =============================================================================
-- HOST CONTIG FLAG (contigs to leave out of a host reference's next derivation)
-- =============================================================================
-- A curated record that a contig of a host reference is not host sequence and
-- must not deplete reads: a contig of GRCh38 or a pangenome haplotype that turns
-- out to carry a virus (chrEBV; an EBV-transformed cell line's assembly), a
-- vector, or another contaminant. A flag changes nothing about the reference it
-- names or the index already built from it. It is read by host-reference-derive,
-- which builds a new host reference from the source minus its flagged contigs.
--
-- Scoped to one reference, unlike qiita.reference_exclusion. A feature is
-- content-addressed and global, so a global block on chrEBV's bytes would also
-- hide them in a viral reference where they are exactly right. "Not host" is a
-- claim about one host reference, so the flag names (reference_idx, feature_idx)
-- and the composite foreign key holds it to a member of that reference. The
-- accession a curator flagged by is not repeated here: it is the member's
-- reference_membership.accession.
--
-- One row per flag event, not per contig. Unflagging is a soft delete
-- (unflagged_at / unflagged_by_idx), so the record of who flagged what, and why,
-- outlives a reversal; a derived reference's snapshot
-- (qiita.reference_derivation_to_host_contig_flag) keeps pointing at the exact
-- rows it excluded. A flag is active while unflagged_at IS NULL; re-flagging a
-- contig inserts a new row.
--
-- The reason bound matches qiita_common.auth_constants.MAX_REASON_LENGTH.
CREATE TABLE qiita.host_contig_flag (
    host_contig_flag_idx BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reference_idx        BIGINT      NOT NULL,
    feature_idx          BIGINT      NOT NULL,
    reason               TEXT        NOT NULL,
    flagged_by_idx       BIGINT      NOT NULL REFERENCES qiita.principal(idx) ON DELETE RESTRICT,
    flagged_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    unflagged_at         TIMESTAMPTZ,
    unflagged_by_idx     BIGINT      REFERENCES qiita.principal(idx) ON DELETE RESTRICT,

    CONSTRAINT host_contig_flag_member
        FOREIGN KEY (reference_idx, feature_idx)
        REFERENCES qiita.reference_membership (reference_idx, feature_idx) ON DELETE RESTRICT,
    CONSTRAINT host_contig_flag_reason_len
        CHECK (char_length(reason) BETWEEN 1 AND 2000),
    CONSTRAINT host_contig_flag_unflag_consistent
        CHECK ((unflagged_at IS NULL) = (unflagged_by_idx IS NULL)),
    -- The target of the derivation snapshot's composite foreign key, which holds a
    -- snapshotted flag to the derivation's source reference.
    CONSTRAINT host_contig_flag_idx_reference_unique UNIQUE (host_contig_flag_idx, reference_idx)
);

-- One active flag per contig; unflagged history accumulates beside it.
CREATE UNIQUE INDEX host_contig_flag_active_uniq
    ON qiita.host_contig_flag (reference_idx, feature_idx)
    WHERE unflagged_at IS NULL;

-- The member foreign key's own index. The partial index above cannot serve the
-- RESTRICT check a membership delete runs (it has no unflagged_at predicate), so
-- without this every member a reference delete removes would scan the flags.
CREATE INDEX host_contig_flag_member_idx
    ON qiita.host_contig_flag (reference_idx, feature_idx);

COMMENT ON TABLE qiita.host_contig_flag IS
    'One flag event: a contig of a host reference curated as not-host (a contaminant). '
    'Scoped to one reference (the composite FK holds it to a member), unlike the global '
    'reference_exclusion. Changes nothing already built: host-reference-derive reads '
    'the active flags to build a new host reference without them. Unflag is a soft '
    'delete; a flag is active while unflagged_at IS NULL.';

-- migrate:down

DROP TABLE IF EXISTS qiita.host_contig_flag;
