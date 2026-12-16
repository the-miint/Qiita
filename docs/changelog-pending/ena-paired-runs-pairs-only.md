### Changed

- **A run imported from ENA or SRA that has pairs stores only its pairs (#1073).** A run
  the ENA Portal calls `PAIRED` used to store its unpaired spots too, with `sequence2`
  NULL, which mixed single and paired reads in one prep_sample; so did a run it calls
  anything else whose copy had pairs. Now both sources store only the pairs, so they
  agree again for SRR and DRR runs, and the stored read count of a run with unpaired
  spots is below its Portal `read_count`. SRA's copy is still compared with the Portal's
  counts on every spot. ENA's copy is compared too, unless it has pairs and the Portal
  lists a third FASTQ for the run, whose unpaired spots ENA's pairs never include. A paired run whose SRA
  copy holds no pairs (an ERR run that NCBI renders unpaired, such as ERR10360961) is
  read from ENA. A run the Portal calls `PAIRED` that has no pairs at any source is now
  refused ("zero read pairs"), where it used to be stored single-end.
- **A FASTQ URL that serves something other than gzip fails the run at once (#1073).**
  miint now tells a page or an empty body apart from a cut transfer
  ([duckdb-miint#460](https://github.com/the-miint/duckdb-miint/issues/460), fixed by
  [duckdb-miint#553](https://github.com/the-miint/duckdb-miint/pull/553)), so such a run
  is recorded `permanent` instead of being retried. This needs the staged miint at mirror
  build `e05509280f` or later; an older one still reports it as a truncated gzip, which
  is retried as before.

### Removed

- **The download of a paired run's third ENA FASTQ (`<run>.fastq.gz`) and its merge
  into the run (#1073)**, with the job's own httpx download, retry loop and md5 check.
