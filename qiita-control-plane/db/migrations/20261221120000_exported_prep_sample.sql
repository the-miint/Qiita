-- migrate:up

-- =============================================================================
-- EXPORTED PREP_SAMPLE (the public handle for one prep_sample)
-- =============================================================================
-- Mints the name that a prep_sample is referred to by outside Qiita: 'QL<n>', where
-- <n> is this table's own idx, never the prep_sample's (CLAUDE.md, opaque
-- identifiers). A biosample's 'QB<n>' cannot tell two prep_samples of one
-- biosample apart, and a 'QM<n>' (exported_identifier) exists only for a
-- processed (processing, prep_sample) pair.
--
-- Not an exported_entity kind: that table deletes a handle with its entity (the
-- exported_entity table comment names the paths), while a published 'QL<n>' must
-- keep resolving after its prep_sample is deleted with its sequenced pool. So this
-- table keeps the retire-on-delete shape of exported_identifier: the FK is
-- ON DELETE SET NULL, a BEFORE DELETE trigger on prep_sample writes the deleted
-- prep_sample's biosample accession and 'QB<n>' onto the row, and
-- retire_detached_exported_prep_sample retires the row when the FK action nulls
-- prep_sample_idx. A published 'QL<n>' therefore keeps saying what it named.
--
-- A soft-retired prep_sample (prep_sample.retired) keeps its live handle: that
-- state is recorded on the prep_sample itself.

CREATE TABLE qiita.exported_prep_sample (
    idx                    BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,

    -- The published handle. GENERATED, not written: Postgres refuses an INSERT
    -- that supplies a value, so it cannot be forged by a caller and cannot be
    -- edited after publication. No code path composes this string.
    export_prep_sample_id  VARCHAR NOT NULL GENERATED ALWAYS AS ('QL' || idx) STORED,

    -- NULL only on a retired row whose prep_sample was deleted
    -- (exported_prep_sample_live_names_prep_sample).
    prep_sample_idx        BIGINT REFERENCES qiita.prep_sample(idx) ON DELETE SET NULL,

    -- What a deleted prep_sample was, written by describe_exported_prep_sample.
    named_biosample_accession         TEXT,
    named_biosample_export_entity_id  TEXT,

    created_by_idx         BIGINT NOT NULL REFERENCES qiita.principal(idx) ON DELETE RESTRICT,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Retirement has no human author today: the only path is the FK action, so
    -- there is no retired_by_idx.
    retired                BOOLEAN NOT NULL DEFAULT false,
    retired_at             TIMESTAMPTZ,
    retire_reason          TEXT,

    CONSTRAINT exported_prep_sample_live_names_prep_sample
        CHECK (retired OR prep_sample_idx IS NOT NULL),

    -- A retired row says which biosample its prep_sample was of. Every biosample
    -- has a QB (exported_entity's mint trigger), so the describe trigger always
    -- finds one.
    CONSTRAINT exported_prep_sample_retired_names_biosample
        CHECK (NOT retired OR named_biosample_export_entity_id IS NOT NULL),

    CONSTRAINT exported_prep_sample_retirement_consistent CHECK (
        (retired = false AND retired_at IS NULL AND retire_reason IS NULL)
        OR
        (retired = true AND retired_at IS NOT NULL AND retire_reason IS NOT NULL)
    )
);

COMMENT ON TABLE qiita.exported_prep_sample IS
    'Public handle (export_prep_sample_id, ''QL<idx>'') for one prep_sample, minted '
    'by tg_mint_exported_prep_sample on insert. Never deleted with its prep_sample, '
    'only retired, so a published handle keeps resolving to a description of what '
    'it named.';
COMMENT ON COLUMN qiita.exported_prep_sample.export_prep_sample_id IS
    'The published handle, ''QL'' || idx. GENERATED ALWAYS: unforgeable by a '
    'caller, cannot drift from idx, immutable after publication.';
COMMENT ON COLUMN qiita.exported_prep_sample.prep_sample_idx IS
    'The prep_sample this handle names. NULL only on a retired row whose '
    'prep_sample was deleted (ON DELETE SET NULL); named_biosample_accession and '
    'named_biosample_export_entity_id then say what it was.';
COMMENT ON COLUMN qiita.exported_prep_sample.named_biosample_accession IS
    'The biosample accession of the deleted prep_sample this row named, written by '
    'qiita.describe_exported_prep_sample when the prep_sample is deleted. NULL '
    'while the prep_sample exists, and when its biosample had no accession.';
COMMENT ON COLUMN qiita.exported_prep_sample.named_biosample_export_entity_id IS
    'The public handle (exported_entity.export_entity_id, ''QB<n>'') of that '
    'biosample, as it was; written with named_biosample_accession. It no longer '
    'resolves once that biosample''s handle is deleted (the exported_entity table '
    'comment names the paths that delete one).';

-- One live handle per prep_sample: the trigger mints one, and nothing mints a
-- second.
CREATE UNIQUE INDEX exported_prep_sample_live_prep_sample
    ON qiita.exported_prep_sample (prep_sample_idx)
    WHERE NOT retired;

-- The public handle is the lookup key for anyone resolving a citation.
CREATE UNIQUE INDEX exported_prep_sample_export_prep_sample_id_unique
    ON qiita.exported_prep_sample (export_prep_sample_id);

-- ---------------------------------------------------------------------------
-- tg_mint_exported_prep_sample
-- ---------------------------------------------------------------------------
CREATE FUNCTION qiita.tg_mint_exported_prep_sample()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO qiita.exported_prep_sample (prep_sample_idx, created_by_idx)
    VALUES (NEW.idx, NEW.created_by_idx);
    RETURN NULL;
END;
$$;

COMMENT ON FUNCTION qiita.tg_mint_exported_prep_sample() IS
    'AFTER INSERT on prep_sample: mints the prep_sample''s QL handle, attributed to '
    'the principal that created the prep_sample.';

CREATE TRIGGER prep_sample_mint_exported_prep_sample
    AFTER INSERT ON qiita.prep_sample
    FOR EACH ROW EXECUTE FUNCTION qiita.tg_mint_exported_prep_sample();

-- ---------------------------------------------------------------------------
-- describe_exported_prep_sample
-- ---------------------------------------------------------------------------
-- BEFORE DELETE, since the FK action runs after the prep_sample row (and the join
-- to its biosample) is gone. It writes while prep_sample_idx is still set, so the
-- live_names_prep_sample CHECK holds; retire_detached_exported_prep_sample
-- retires the row when the FK action nulls prep_sample_idx afterwards.
CREATE FUNCTION qiita.describe_exported_prep_sample()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    UPDATE qiita.exported_prep_sample eps
       SET named_biosample_accession = bs.biosample_accession,
           named_biosample_export_entity_id = ee.export_entity_id
      FROM qiita.biosample bs
      LEFT JOIN qiita.exported_entity ee ON ee.biosample_idx = bs.idx
     WHERE eps.prep_sample_idx = OLD.idx
       AND bs.idx = OLD.biosample_idx;
    RETURN OLD;
END;
$$;

COMMENT ON FUNCTION qiita.describe_exported_prep_sample() IS
    'BEFORE DELETE on prep_sample: writes the biosample accession and its '
    'export_entity_id onto the prep_sample''s exported_prep_sample row, before the '
    'FK action nulls prep_sample_idx and retire_detached_exported_prep_sample '
    'retires the row.';

CREATE TRIGGER prep_sample_describe_exported_prep_sample
    BEFORE DELETE ON qiita.prep_sample
    FOR EACH ROW EXECUTE FUNCTION qiita.describe_exported_prep_sample();

-- ---------------------------------------------------------------------------
-- retire_detached_exported_prep_sample
-- ---------------------------------------------------------------------------
CREATE FUNCTION qiita.retire_detached_exported_prep_sample()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT NEW.retired AND NEW.prep_sample_idx IS NULL AND OLD.prep_sample_idx IS NOT NULL THEN
        NEW.retired := true;
        NEW.retired_at := now();
        NEW.retire_reason :=
            'the prep_sample this handle named was deleted; '
            'named_biosample_accession and named_biosample_export_entity_id say '
            'which biosample it was of';
    END IF;
    RETURN NEW;
END;
$$;

COMMENT ON FUNCTION qiita.retire_detached_exported_prep_sample() IS
    'Retires an exported_prep_sample whose prep_sample_idx was just nulled by the '
    'ON DELETE SET NULL. Required for that FK action to satisfy the '
    'live_names_prep_sample CHECK: without it deleting a prep_sample fails.';

CREATE TRIGGER exported_prep_sample_retire_detached
    BEFORE UPDATE OF prep_sample_idx ON qiita.exported_prep_sample
    FOR EACH ROW EXECUTE FUNCTION qiita.retire_detached_exported_prep_sample();

-- =============================================================================
-- BACKFILL: a handle for every prep_sample that predates the trigger
--
-- Runs after the mint trigger is created, in the same transaction: creating it
-- waits out every in-flight insert and blocks new ones until commit, so each
-- prep_sample is either visible here or minted by the trigger.
-- =============================================================================

INSERT INTO qiita.exported_prep_sample (prep_sample_idx, created_by_idx)
SELECT idx, created_by_idx FROM qiita.prep_sample;

-- Fail the migration, and so roll all of it back, if any prep_sample was left
-- without a live handle.
DO $$
DECLARE
    unhandled BIGINT;
BEGIN
    SELECT count(*) INTO unhandled
      FROM qiita.prep_sample ps
     WHERE NOT EXISTS (SELECT 1 FROM qiita.exported_prep_sample eps
                        WHERE eps.prep_sample_idx = ps.idx AND NOT eps.retired);
    IF unhandled > 0 THEN
        RAISE EXCEPTION 'exported_prep_sample backfill left % prep_sample(s) without a handle',
            unhandled;
    END IF;
END;
$$;


-- migrate:down

DROP TRIGGER IF EXISTS exported_prep_sample_retire_detached ON qiita.exported_prep_sample;
DROP TRIGGER IF EXISTS prep_sample_describe_exported_prep_sample ON qiita.prep_sample;
DROP TRIGGER IF EXISTS prep_sample_mint_exported_prep_sample ON qiita.prep_sample;
DROP FUNCTION IF EXISTS qiita.retire_detached_exported_prep_sample();
DROP FUNCTION IF EXISTS qiita.describe_exported_prep_sample();
DROP FUNCTION IF EXISTS qiita.tg_mint_exported_prep_sample();
DROP TABLE IF EXISTS qiita.exported_prep_sample;
