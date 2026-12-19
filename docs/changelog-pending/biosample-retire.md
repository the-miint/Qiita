### Added

- **A system_admin can retire a biosample made by mistake (#TBD).**
  `PATCH /api/v1/admin/biosample/{biosample_idx}/retired` with `{"reason": "..."}`, or
  `qiita biosample retire --biosample-idx B --reason "..."`, retires the biosample and
  records who retired it, when and why. Retirement is terminal, and retiring one that is
  already retired changes nothing. It is refused with a 409 when the biosample has any
  prep_sample, carries a BioSample or ENA sample accession, or has a recorded submission
  attempt. A retired biosample drops out of its studies' biosample lists, lookups and
  feature tables, as before.
