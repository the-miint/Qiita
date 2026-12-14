### Changed

- **A DoGet stream carries its own row count, so a stream is no longer preceded by a second query that counts it.** The data plane ends every DoGet with a message holding no data and the number of rows sent; the jobs, the control plane and the CLIs check the stream against it and fail when it is missing (a stream cut short) or differs. A roster-scoped read now takes about half as long as before (a 30,000-feature taxonomy read: 1.33 s to 0.67 s). `count_doget` stays, for the masked-read export's skip check and for clients installed before this change.
