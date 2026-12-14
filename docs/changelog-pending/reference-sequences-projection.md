### Added

- **A `reference_sequences` DoGet ticket can be projected.** `POST /api/v1/reference/{reference_idx}/ticket/doget` takes an optional `columns` list, for a table that accepts one (`reference_sequences` now does: `feature_idx`, `sequence_hash`, `sequence_length_bp`); an unknown column, or `columns` on a table that takes none, is a 422. The shard roster, the feature-table job and `qiita feature-table` read only lengths and now leave out `sequence_hash`, which was 70% of the stream's bytes (a 200,000-feature reference: 11.2 MB to 3.2 MB).
