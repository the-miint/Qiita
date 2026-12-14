-- migrate:up

-- =============================================================================
-- GENOME-SUBSET DERIVATION (a reference holding only some of its source's genomes)
-- =============================================================================
-- A genome-subset derivation copies the source's members that are linked to one of
-- the genomes it names, with their taxonomy. The genomes are snapshotted when it is
-- derived, as a host derivation's flags are, so what an already-built reference
-- claims to hold does not change.
--
-- Every foreign key here restricts deletes: a snapshotted genome cannot be deleted out
-- from under the reference that holds it.
ALTER TABLE qiita.reference_derivation
    DROP CONSTRAINT reference_derivation_method_check;
ALTER TABLE qiita.reference_derivation
    ADD CONSTRAINT reference_derivation_method_check
    CHECK (method IN ('host_contig_exclusion', 'genome_subset'));

-- source_reference_idx rides on each row so the composite foreign key holds the
-- snapshot to its derivation's source, as on reference_derivation_to_host_contig_flag.
CREATE TABLE qiita.reference_derivation_to_genome (
    reference_idx        BIGINT NOT NULL,
    source_reference_idx BIGINT NOT NULL,
    genome_idx           BIGINT NOT NULL
                         REFERENCES qiita.genome (genome_idx) ON DELETE RESTRICT,
    PRIMARY KEY (reference_idx, genome_idx),
    CONSTRAINT reference_derivation_to_genome_derivation
        FOREIGN KEY (reference_idx, source_reference_idx)
        REFERENCES qiita.reference_derivation (reference_idx, source_reference_idx)
        ON DELETE RESTRICT
);

CREATE INDEX reference_derivation_to_genome_genome_idx
    ON qiita.reference_derivation_to_genome (genome_idx);

COMMENT ON TABLE qiita.reference_derivation_to_genome IS
    'The genomes a genome-subset derived reference holds, fixed when it was derived. '
    'Its members are the source''s members linked to one of them.';

-- migrate:down

DROP TABLE IF EXISTS qiita.reference_derivation_to_genome;
-- A genome-subset derived reference stays, with its membership, as a reference with
-- no derivation recorded.
DELETE FROM qiita.reference_derivation WHERE method = 'genome_subset';
ALTER TABLE qiita.reference_derivation
    DROP CONSTRAINT reference_derivation_method_check;
ALTER TABLE qiita.reference_derivation
    ADD CONSTRAINT reference_derivation_method_check
    CHECK (method IN ('host_contig_exclusion'));
