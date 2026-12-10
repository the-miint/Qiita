-- A download_integrity_check value for an ENA run miint read without checking some
-- file's md5 (IntegrityCheck.FASTQ_MD5_SKIPPED).

-- migrate:up
ALTER TABLE qiita.sequenced_sample
  DROP CONSTRAINT sequenced_sample_download_integrity_check_check,
  ADD CONSTRAINT sequenced_sample_download_integrity_check_check
    CHECK (download_integrity_check IN (
      'fastq_md5', 'fastq_md5_skipped', 'portal_counts', 'sra_checksums'
    )),
  DROP CONSTRAINT sequenced_sample_reads_source_pair,
  -- Written so a NULL never makes it pass: a CHECK that evaluates to NULL is satisfied.
  ADD CONSTRAINT sequenced_sample_reads_source_pair CHECK (
    CASE reads_source
      WHEN 'ena' THEN download_integrity_check IS NOT NULL
        AND download_integrity_check IN ('fastq_md5', 'fastq_md5_skipped')
      WHEN 'sra' THEN download_integrity_check IS NOT NULL
        AND download_integrity_check IN ('portal_counts', 'sra_checksums')
      ELSE download_integrity_check IS NULL
    END
  );

COMMENT ON COLUMN qiita.sequenced_sample.download_integrity_check IS
  'The check the stored reads passed, or fastq_md5_skipped where an md5 check was skipped; '
  'values mirror qiita_common.models.ena_import.IntegrityCheck, whose docstring says what '
  'each means. Set together with reads_source, and only with the source the check belongs to.';

-- migrate:down
-- sequenced_sample_publication_lock refuses this UPDATE once such a row's prep_sample is published.
UPDATE qiita.sequenced_sample
  SET reads_source = NULL, download_integrity_check = NULL
  WHERE download_integrity_check = 'fastq_md5_skipped';

ALTER TABLE qiita.sequenced_sample
  DROP CONSTRAINT sequenced_sample_reads_source_pair,
  DROP CONSTRAINT sequenced_sample_download_integrity_check_check,
  ADD CONSTRAINT sequenced_sample_download_integrity_check_check
    CHECK (download_integrity_check IN ('fastq_md5', 'portal_counts', 'sra_checksums')),
  ADD CONSTRAINT sequenced_sample_reads_source_pair CHECK (
    CASE reads_source
      WHEN 'ena' THEN download_integrity_check IS NOT DISTINCT FROM 'fastq_md5'
      WHEN 'sra' THEN download_integrity_check IS NOT NULL
        AND download_integrity_check IN ('portal_counts', 'sra_checksums')
      ELSE download_integrity_check IS NULL
    END
  );

COMMENT ON COLUMN qiita.sequenced_sample.download_integrity_check IS
  'The check the stored reads passed; values mirror '
  'qiita_common.models.ena_import.IntegrityCheck, whose docstring says what each means. '
  'Set together with reads_source, and only with the source the check belongs to.';
