### Changed

- **A run imported from ENA or SRA is stored all paired or all single-end (#1073).** A run
  with both pairs and unpaired spots used to store both, with `sequence2` NULL on the
  unpaired ones, which mixed single and paired reads in one prep_sample. Now each run is
  stored one way, chosen from its Portal `library_layout` and how many of its spots are
  pairs, by the rule in [`docs/runbooks/ena-import.md`](../../runbooks/ena-import.md) ("A run
  is stored all paired or all single-end"): stored paired, it drops its unpaired spots;
  stored single-end, the mates of its pairs. SRA and ENA store the same pairs again for
  SRR and DRR runs, and a run that drops unpaired spots stores fewer reads than its Portal
  `read_count`. A run the Portal calls `PAIRED` that has no pairs at any source is now
  refused ("zero read pairs"), where it used to be stored single-end. A run whose Portal
  rows disagree on `library_layout`, FASTQ count or which files miint reads unchecked, not only on
  counts, or whose layout is neither `PAIRED` nor `SINGLE` exactly (`paired` included,
  as miint matches the layout case-sensitively:
  [duckdb-miint#595](https://github.com/the-miint/duckdb-miint/pull/595)), is now refused. ENA's pairs of a `PAIRED` run whose Portal record lists a third FASTQ are not
  compared with the Portal's counts, which include that file's unpaired spots; such a copy
  is refused when its md5s go unchecked, before any file is fetched when the Portal's
  `fastq_md5` gives no digest for its `_1` or `_2` FASTQ (the two files miint reads), and
  the run falls back to the next source.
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
