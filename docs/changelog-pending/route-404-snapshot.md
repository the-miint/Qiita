### Changed

- **`GET /qc-check/{prep_sample_idx}` answers a missing prep_sample with `prep_sample N not
  found` (#1020),** as `PATCH /prep-sample/{prep_sample_idx}/retired` and the
  work-ticket submit do; it said `prep_sample_idx N not found`.
- **The control plane's `<label> <idx> not found` 404 details come from
  `resource_not_found_detail` (#1020).** The hand-built details moved onto it with their
  labels unchanged, so no other detail's wording changes.
- **Route handlers that read one REPEATABLE READ snapshot open it through
  `get_snapshot_conn_factory` (#1020).** The transaction is the same, except that
  `GET /reference/{reference_idx}/derivation`'s is now read-only as well.
