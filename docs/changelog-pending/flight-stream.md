### Added

- **A `reference_sequences` DoGet ticket can be projected (#1076).** `POST /api/v1/reference/{reference_idx}/ticket/doget` takes an optional `columns` list, for a table that accepts one (`reference_sequences` now does: `feature_idx`, `sequence_hash`, `sequence_length_bp`); an unknown column, or `columns` on a table that takes none, is a 422. The shard roster, the feature-table job and `qiita feature-table` read only lengths and now leave out `sequence_hash`, which was 70% of the stream's bytes (a 200,000-feature reference: 11.2 MB to 3.2 MB, measured on one workstation).

### Changed

- **A DoGet stream carries its own row count, so a stream is no longer preceded by a second query that counts it (#1076).** The data plane ends every DoGet with a message holding no data and the number of rows sent; the jobs, the control plane and the CLIs check the stream against it and fail when it is missing (a stream cut short) or differs. A roster-scoped read now takes about half as long as before (a 30,000-feature taxonomy read: 1.33 s to 0.67 s, end to end over loopback on one workstation). `count_doget` stays, for the masked-read export's skip check and for clients installed before this change.
- **DoGet batches are coalesced to about 2 MB (#1076).** The data plane sent one Arrow batch per 2048-row DuckDB chunk; it now joins chunks up to the size at which a Flight message is split. A 3M-row alignment stream goes out as 147 messages instead of 1,465, and with `qiita-ipc-compression: zstd` it takes about 23% less time (over loopback on one workstation).
