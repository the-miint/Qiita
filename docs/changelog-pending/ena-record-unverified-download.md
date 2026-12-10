### Fixed

- **An ENA run read without an md5 check is recorded as such (#1037).** A run whose
  FASTQ miint read without checking its md5, most often because ENA lists no
  `fastq_md5` for the file, was recorded `download_integrity_check = fastq_md5`. It is now
  `fastq_md5_skipped`, read from the warning that miint writes to `miint_warnings()`
  (duckdb-miint#536), whose text miint's docs do not give yet (duckdb-miint#556
  documents it, and makes a paired run whose second file is empty warn too); one
  unchecked file is enough. From now on, under a staged miint with duckdb-miint#536,
  `fastq_md5` means every FASTQ of the run was checked; runs stored
  earlier are not relabeled. Runs from SRA are unchanged. A new compute-readiness row,
  `miint-ena-md5-skip-warning`, fails the deploy when the staged miint predates
  duckdb-miint#536.
