-- Per-run download source on a sequenced_sample: where its stored reads came from.

-- migrate:up
ALTER TABLE qiita.sequenced_sample
  ADD COLUMN download_source          TEXT
    CONSTRAINT sequenced_sample_download_source_check
    CHECK (download_source IN ('sra', 'ena')),
  ADD COLUMN download_integrity_check TEXT
    CONSTRAINT sequenced_sample_download_integrity_check_check
    CHECK (download_integrity_check IN ('fastq_md5', 'portal_counts', 'sra_checksums')),
  -- Both or neither, and each check only with the source it belongs to (the
  -- IntegrityCheck docstring says which). Written so a NULL never makes it pass:
  -- a CHECK that evaluates to NULL is satisfied.
  ADD CONSTRAINT sequenced_sample_download_source_pair CHECK (
    CASE download_source
      WHEN 'ena' THEN download_integrity_check IS NOT DISTINCT FROM 'fastq_md5'
      WHEN 'sra' THEN download_integrity_check IS NOT NULL
        AND download_integrity_check IN ('portal_counts', 'sra_checksums')
      ELSE download_integrity_check IS NULL
    END
  );

COMMENT ON COLUMN qiita.sequenced_sample.download_source IS
  'Where the run''s stored reads were downloaded from: sra (NCBI''s SRA object) or ena '
  '(ENA''s FASTQs). Values mirror qiita_common.models.ena_import.DownloadSource. NULL for '
  'a run not yet stored, or stored before sources were recorded. Set together with '
  'download_integrity_check.';
COMMENT ON COLUMN qiita.sequenced_sample.download_integrity_check IS
  'The check the stored reads passed; values mirror '
  'qiita_common.models.ena_import.IntegrityCheck, whose docstring says what each means. '
  'Set together with download_source, and only with the source the check belongs to.';

-- migrate:down
ALTER TABLE qiita.sequenced_sample
  DROP CONSTRAINT sequenced_sample_download_source_pair,
  DROP COLUMN download_integrity_check,
  DROP COLUMN download_source;
