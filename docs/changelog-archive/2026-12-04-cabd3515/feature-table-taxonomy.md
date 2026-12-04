### Added

- **A feature table's taxonomy, on request (#858).** A `POST /feature-table` request may name a
  reference by its public `(name, version)` handle (`taxonomy`); each row of the answer's
  stream then also carries its feature's lineage under that reference, a column per rank
  `(domain … strain)` with its `d__/p__…` prefix, and the stream's metadata records which
  reference classified it. A feature the reference does not classify keeps its rows with
  NULL ranks rather than being dropped. An unknown reference is a 404; one that is not
  `active`/`indexing`, or that cannot classify (a host reference, or a kind other than a
  sequence reference or a taxonomy authority), is a 409; one that holds two rows for a
  feature is a 500, refused before any handle is minted.
  `qiita feature-table select --taxonomy NAME VERSION` writes it beside the bundle as
  `<stem>.taxonomy.parquet` and records the reference in the manifest; `--classified-only`
  keeps only the features that the reference classifies, narrowed on the caller's machine from the
  table it downloaded, and refuses a reference that classifies none of them.
