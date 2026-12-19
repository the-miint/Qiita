### Added

- **A system_admin can retire a biosample made by mistake (#TBD).**
  `PATCH /api/v1/admin/biosample/{biosample_idx}/retired` with `{"reason": "..."}`, or
  `qiita biosample retire --biosample-idx B --reason "..."`, retires the biosample and
  its active study links, recording who retired them, when and why. Retirement is
  terminal, and retiring one that is already retired changes nothing. It is refused with
  a 409 when the biosample has any prep_sample, carries a BioSample or ENA sample
  accession, or has a recorded submission attempt. A retired biosample is left out of
  its studies' biosample lists, and no prep_sample can be linked to it in those
  studies.
