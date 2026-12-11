-- An ENA experiment (one library) may have several runs, one per lane, and each run
-- is its own sequenced_sample, so the runs share the experiment accession. The
-- UNIQUE constraint on it gives way to a rule that lets the accession repeat only
-- within one biosample, as ENA ties an experiment to exactly one sample.

-- migrate:up
-- The rule is held as a row per accession naming its biosample, so concurrent
-- writers of one accession meet on that row's primary key and its row locks, and a
-- transaction setting many accessions (an ENA import registers a whole study in
-- one) holds no lock-table entry per accession.
CREATE TABLE qiita.ena_experiment (
    ena_experiment_accession VARCHAR(50) PRIMARY KEY,
    biosample_idx            BIGINT NOT NULL REFERENCES qiita.biosample(idx) ON DELETE RESTRICT
);

CREATE INDEX ena_experiment_biosample_idx ON qiita.ena_experiment (biosample_idx);

COMMENT ON TABLE qiita.ena_experiment IS
  'The biosample each ENA experiment accession held by a sequenced_sample belongs '
  'to: one row per accession, kept by triggers on qiita.sequenced_sample and '
  'written by nothing else. A row exists exactly while some sequenced_sample holds '
  'its accession, and every such sequenced_sample is of its biosample_idx.';

-- The UNIQUE constraint still holds here, so each accession has one sequenced_sample
-- and so one biosample.
INSERT INTO qiita.ena_experiment (ena_experiment_accession, biosample_idx)
SELECT ss.ena_experiment_accession, ps.biosample_idx
  FROM qiita.sequenced_sample ss
  JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx
 WHERE ss.ena_experiment_accession IS NOT NULL;

ALTER TABLE qiita.sequenced_sample
  DROP CONSTRAINT sequenced_sample_ena_experiment_accession_unique;

CREATE INDEX sequenced_sample_ena_experiment_accession
  ON qiita.sequenced_sample (ena_experiment_accession)
  WHERE ena_experiment_accession IS NOT NULL;

COMMENT ON COLUMN qiita.sequenced_sample.ena_experiment_accession IS
  'ENA-assigned experiment accession. NULL until the experiment submission has '
  'succeeded and ENA has returned an accession. The runs of one experiment (one '
  'library sequenced on several lanes) are one sequenced_sample each and share it, '
  'so it does not identify a row: ena_run_accession does. Every sequenced_sample '
  'holding one accession is of the biosample qiita.ena_experiment names for it '
  '(sequenced_sample_ena_experiment_accession_one_biosample).';

-- Claims the accession for this row's biosample, or refuses it when another
-- biosample holds it. The refusal is a unique_violation naming the rule as its
-- constraint, so a caller handles it as it handled the UNIQUE constraint this
-- replaces.
--
-- Concurrent writers serialize on the ena_experiment row: a second inserter of a
-- new accession waits on the first's primary-key entry, and a writer of a claimed
-- accession holds the row FOR KEY SHARE until it commits, so the release below
-- cannot drop a claim this transaction is about to rely on. The loop retries when
-- a release deleted the row between the INSERT and the SELECT. FOR SHARE on the
-- prep_sample keeps its biosample_idx from changing under the claim until commit.
CREATE FUNCTION qiita.sequenced_sample_ena_experiment_accession_one_biosample()
RETURNS trigger AS $$
DECLARE
  this_biosample_idx    BIGINT;
  claimed_biosample_idx BIGINT;
BEGIN
  IF NEW.ena_experiment_accession IS NULL THEN
    RETURN NEW;
  END IF;

  SELECT biosample_idx INTO this_biosample_idx
    FROM qiita.prep_sample WHERE idx = NEW.prep_sample_idx
     FOR SHARE;
  IF this_biosample_idx IS NULL THEN
    -- No such prep_sample: the foreign key refuses the row, under its own name.
    RETURN NEW;
  END IF;

  LOOP
    SELECT biosample_idx INTO claimed_biosample_idx
      FROM qiita.ena_experiment
     WHERE ena_experiment_accession = NEW.ena_experiment_accession
       FOR KEY SHARE;
    EXIT WHEN FOUND;
    INSERT INTO qiita.ena_experiment (ena_experiment_accession, biosample_idx)
      VALUES (NEW.ena_experiment_accession, this_biosample_idx)
      ON CONFLICT (ena_experiment_accession) DO NOTHING;
  END LOOP;

  IF claimed_biosample_idx <> this_biosample_idx THEN
    RAISE EXCEPTION 'ena_experiment_accession % is already held by a sequenced_sample of biosample %',
        NEW.ena_experiment_accession, claimed_biosample_idx
      USING ERRCODE = 'unique_violation',
            CONSTRAINT = 'sequenced_sample_ena_experiment_accession_one_biosample',
            DETAIL = format(
              'ena_experiment_accession=%s, biosample_idx=%s, other_biosample_idx=%s',
              NEW.ena_experiment_accession, this_biosample_idx, claimed_biosample_idx
            );
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER sequenced_sample_ena_experiment_accession_one_biosample
  BEFORE INSERT OR UPDATE OF ena_experiment_accession, prep_sample_idx
  ON qiita.sequenced_sample
  FOR EACH ROW EXECUTE FUNCTION qiita.sequenced_sample_ena_experiment_accession_one_biosample();

-- Drops the claim once no sequenced_sample holds the accession, so another
-- biosample may then take it. Locking the claim first waits out any writer still
-- holding it FOR KEY SHARE; the holder check after it reads a fresh snapshot, so it
-- sees that writer's row once it has committed.
CREATE FUNCTION qiita.sequenced_sample_ena_experiment_release()
RETURNS trigger AS $$
BEGIN
  IF OLD.ena_experiment_accession IS NULL
     OR (TG_OP = 'UPDATE'
         AND NEW.ena_experiment_accession IS NOT DISTINCT FROM OLD.ena_experiment_accession) THEN
    RETURN NULL;
  END IF;

  PERFORM 1 FROM qiita.ena_experiment
   WHERE ena_experiment_accession = OLD.ena_experiment_accession
     FOR UPDATE;
  IF NOT EXISTS (
    SELECT 1 FROM qiita.sequenced_sample
     WHERE ena_experiment_accession = OLD.ena_experiment_accession
  ) THEN
    DELETE FROM qiita.ena_experiment
     WHERE ena_experiment_accession = OLD.ena_experiment_accession;
  END IF;
  RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER sequenced_sample_ena_experiment_release
  AFTER UPDATE OF ena_experiment_accession OR DELETE
  ON qiita.sequenced_sample
  FOR EACH ROW EXECUTE FUNCTION qiita.sequenced_sample_ena_experiment_release();

-- A prep_sample moved to another biosample would carry its sequenced_samples'
-- experiment accessions away from the biosample their claim names, so the move is
-- refused while any of them holds one.
CREATE FUNCTION qiita.prep_sample_biosample_held_by_ena_experiment()
RETURNS trigger AS $$
DECLARE
  held TEXT;
BEGIN
  IF NEW.biosample_idx IS NOT DISTINCT FROM OLD.biosample_idx THEN
    RETURN NEW;
  END IF;

  SELECT string_agg(DISTINCT ena_experiment_accession, ', ') INTO held
    FROM qiita.sequenced_sample
   WHERE prep_sample_idx = NEW.idx
     AND ena_experiment_accession IS NOT NULL;
  IF held IS NOT NULL THEN
    RAISE EXCEPTION 'prep_sample % cannot move from biosample % to %: its sequenced_samples hold ENA experiment accession(s) %',
        NEW.idx, OLD.biosample_idx, NEW.biosample_idx, held
      USING ERRCODE = 'check_violation',
            CONSTRAINT = 'prep_sample_biosample_held_by_ena_experiment';
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER prep_sample_biosample_held_by_ena_experiment
  BEFORE UPDATE OF biosample_idx
  ON qiita.prep_sample
  FOR EACH ROW EXECUTE FUNCTION qiita.prep_sample_biosample_held_by_ena_experiment();

-- migrate:down
-- Re-adding UNIQUE fails once an experiment's runs share the accession. Refuse with
-- the accessions named, rather than a bare duplicate-key error; folding or clearing
-- those rows is a data decision the rollback does not make.
DO $$
DECLARE
  shared TEXT;
BEGIN
  SELECT string_agg(ena_experiment_accession, ', ' ORDER BY ena_experiment_accession)
    INTO shared
    FROM (
      SELECT ena_experiment_accession
        FROM qiita.sequenced_sample
       WHERE ena_experiment_accession IS NOT NULL
       GROUP BY ena_experiment_accession
      HAVING count(*) > 1
    ) d;
  IF shared IS NOT NULL THEN
    RAISE EXCEPTION 'cannot restore UNIQUE (ena_experiment_accession): these accessions are held by more than one sequenced_sample: %', shared;
  END IF;
END;
$$;

DROP TRIGGER prep_sample_biosample_held_by_ena_experiment ON qiita.prep_sample;
DROP FUNCTION qiita.prep_sample_biosample_held_by_ena_experiment();
DROP TRIGGER sequenced_sample_ena_experiment_release ON qiita.sequenced_sample;
DROP FUNCTION qiita.sequenced_sample_ena_experiment_release();
DROP TRIGGER sequenced_sample_ena_experiment_accession_one_biosample
  ON qiita.sequenced_sample;
DROP FUNCTION qiita.sequenced_sample_ena_experiment_accession_one_biosample();
DROP INDEX qiita.sequenced_sample_ena_experiment_accession;
DROP TABLE qiita.ena_experiment;

ALTER TABLE qiita.sequenced_sample
  ADD CONSTRAINT sequenced_sample_ena_experiment_accession_unique
    UNIQUE (ena_experiment_accession);

COMMENT ON COLUMN qiita.sequenced_sample.ena_experiment_accession IS
  'ENA-assigned experiment accession. NULL until the experiment '
  'submission has succeeded and ENA has returned an accession. Parallels '
  'biosample.biosample_accession in role.';
