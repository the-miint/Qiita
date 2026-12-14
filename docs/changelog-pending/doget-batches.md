### Changed

- **DoGet batches are coalesced to about 2 MB.** The data plane sent one Arrow batch per 2048-row DuckDB chunk; it now joins chunks up to the size at which a Flight message is split. A 3M-row alignment stream goes out as 147 messages instead of 1,465, and with `qiita-ipc-compression: zstd` it takes about 23% less time.
