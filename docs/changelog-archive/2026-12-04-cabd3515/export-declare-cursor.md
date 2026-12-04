### Fixed

- **Control-plane Parquet exports read Postgres through a `DECLARE`d cursor, so the
  first fetch no longer has to run the whole query (#980).** The workspace exports
  that a job reads (the reference and de novo genome maps, the subject genome map) and the
  Parquet bodies of the genome-map and assembly-membership routes previously ran their
  query through asyncpg's protocol-level cursor. Postgres plans that as a plain query,
  so for the de novo genome map the first 10,000-row fetch ran the whole scan and
  aggregate of `qiita.assembly_membership`. With the table out of the DB VM's page cache
  that took 31.87 s against the pool's 10 s `command_timeout`, and
  `estimate-feature-table` failed at submission. A `DECLARE`d cursor gets a plan that
  returns rows early; each `FETCH` is its own statement under the timeout. Cold, the
  de novo export's slowest fetch was 2.79 s, but the whole export took 174 s against
  32 s before. Only the de novo query was measured.
- **These exports convert each batch to Arrow and write its Parquet row groups in a
  worker thread (#980),** so the control plane keeps serving its other requests and
  tickets while an export runs. Previously that work ran on the event loop.
