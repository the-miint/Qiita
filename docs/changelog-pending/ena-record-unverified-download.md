### Fixed

- **An ENA run read without an md5 check is recorded as such (#1037).** A run whose
  FASTQ miint read without checking its md5, most often because ENA lists no
  `fastq_md5` for the file, was recorded `download_integrity_check = fastq_md5`. It is now
  `fastq_md5_skipped`, read from the warning that miint writes to `miint_warnings()`
  (duckdb-miint#536); one unchecked file is enough. A `PAIRED` run whose second FASTQ
  is empty is still recorded `fastq_md5` until a staged miint has duckdb-miint#556
  (duckdb-miint#551). Runs stored earlier are not relabeled. Runs from SRA are unchanged. A new compute-readiness row,
  `miint-ena-md5-skip-warning`, fails the deploy when the staged miint predates
  duckdb-miint#536.
