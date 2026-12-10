-- An ENA experiment (one library) may have several runs, one per lane, and each run
-- is its own sequenced_sample, so the runs share the experiment accession. The
-- UNIQUE constraint on it becomes a trigger that lets the accession repeat only
-- within one biosample, as ENA ties an experiment to exactly one sample.

-- migrate:up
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
  'holding one accession is of the same biosample '
  '(sequenced_sample_ena_experiment_accession_one_biosample).';

-- Raised as a unique_violation naming the rule as its constraint, so a caller
-- handles it as it handled the UNIQUE constraint this replaces. The advisory lock
-- serializes writers of one accession: without it, two transactions each giving
-- the accession to a different biosample would both find no conflicting row.
-- prep_sample.biosample_idx is not rewritten by any write path, so checking on
-- this table's writes alone holds the rule.
CREATE FUNCTION qiita.sequenced_sample_ena_experiment_accession_one_biosample()
RETURNS trigger AS $$
DECLARE
  this_biosample_idx  BIGINT;
  other_biosample_idx BIGINT;
BEGIN
  IF NEW.ena_experiment_accession IS NULL THEN
    RETURN NEW;
  END IF;

  PERFORM pg_advisory_xact_lock(
    x'0E5A0001'::int, hashtext(NEW.ena_experiment_accession)
  );

  SELECT biosample_idx INTO this_biosample_idx
    FROM qiita.prep_sample WHERE idx = NEW.prep_sample_idx;

  SELECT ps.biosample_idx INTO other_biosample_idx
    FROM qiita.sequenced_sample ss
    JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx
   WHERE ss.ena_experiment_accession = NEW.ena_experiment_accession
     AND ps.biosample_idx <> this_biosample_idx
   LIMIT 1;

  IF other_biosample_idx IS NOT NULL THEN
    RAISE EXCEPTION 'ena_experiment_accession % is already held by a sequenced_sample of biosample %',
        NEW.ena_experiment_accession, other_biosample_idx
      USING ERRCODE = 'unique_violation',
            CONSTRAINT = 'sequenced_sample_ena_experiment_accession_one_biosample',
            DETAIL = format(
              'ena_experiment_accession=%s, biosample_idx=%s, other_biosample_idx=%s',
              NEW.ena_experiment_accession, this_biosample_idx, other_biosample_idx
            );
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER sequenced_sample_ena_experiment_accession_one_biosample
  BEFORE INSERT OR UPDATE OF ena_experiment_accession, prep_sample_idx
  ON qiita.sequenced_sample
  FOR EACH ROW EXECUTE FUNCTION qiita.sequenced_sample_ena_experiment_accession_one_biosample();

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

DROP TRIGGER sequenced_sample_ena_experiment_accession_one_biosample
  ON qiita.sequenced_sample;
DROP FUNCTION qiita.sequenced_sample_ena_experiment_accession_one_biosample();
DROP INDEX qiita.sequenced_sample_ena_experiment_accession;

ALTER TABLE qiita.sequenced_sample
  ADD CONSTRAINT sequenced_sample_ena_experiment_accession_unique
    UNIQUE (ena_experiment_accession);

COMMENT ON COLUMN qiita.sequenced_sample.ena_experiment_accession IS
  'ENA-assigned experiment accession. NULL until the experiment '
  'submission has succeeded and ENA has returned an accession. Parallels '
  'biosample.biosample_accession in role.';
