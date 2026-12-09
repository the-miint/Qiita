### Added

- **A host contig can be flagged by its sequence, and masked rather than left out
  (#1012).** `qiita-admin reference host-contig-flag add --sequence-file F [--contig NAME …]
  [--mask-bed B]` hashes the FASTA's records the way a load does and flags the members
  holding that sequence, so a reference whose members carry no accession (one loaded
  before accessions were stored) can be flagged. POST `/reference/{idx}/host-contig-flag`
  takes them as `sequences`. A record the BED names is masked over its intervals
  (0-based, half-open, on the record's strand as the FASTA holds it) instead of left
  out; `host-contig-flag list` shows each flag's name, length and intervals. Re-flagging
  a contig with other intervals, or by accession or `feature_idx` while it is masked, is
  a `409`: unflag it first.

### Changed

- **`host-reference-derive` 1.1.0 masks contigs (#1012).** A contig whose flag masks
  regions of it is replaced in the derived reference by a copy with those regions as Ns,
  on whichever strand the source stored, minted as a new feature listed under its
  contig's accession (the header it was flagged by, for a contig with none) and carrying
  its contig's taxonomy; the source's own feature is untouched.
  The ticket fails before minting if the stored contig matches neither strand of the
  flagged sequence, or if a mask changes nothing. The masking is assembled in SQL until
  miint has an interval-masking scalar (duckdb-miint#543). Syncing 1.1.0 deprecates
  1.0.0, and `qiita reference derive-host` submits 1.1.0.
- **The host index rebuild runbook flags by sequence (#1012).**
  [`docs/runbooks/host-index-rebuild.md`](../runbooks/host-index-rebuild.md) now leaves
  `chrEBV` out and masks the 23 kb EBV stretch of `HG02738#2#JBJXQK010000057.1`, flagging
  both from the source FASTA with a BED, because `HPRCr2-hg38-T2TCHM13v2.0-gencode49`
  v1.0's members have no accession.
