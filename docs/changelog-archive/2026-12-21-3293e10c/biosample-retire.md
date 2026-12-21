### Added

- **A system_admin can retire a biosample made by mistake, and un-retire it (#1113).**
  `PATCH /api/v1/admin/biosample/{biosample_idx}/retired` with
  `{"retired": true, "reason": "..."}`, or `qiita biosample retire --biosample-idx B
  --reason "..."`, retires the biosample, recording who retired it, when and why;
  `{"retired": false}`, or `qiita biosample un-retire --biosample-idx B`, clears that.
  Setting the state a biosample already has changes nothing. Retiring is refused with a
  409 when the biosample has any prep_sample, carries a BioSample or ENA sample
  accession, or has a recorded submission attempt. Its study links are left as they are.
  A retired biosample is left out of its studies' biosample lists, and creating a
  sequenced sample on it is refused with a 409. That includes a control that a
  presubmitted preflight names: un-retire it before its sequenced sample is created.

### Changed

- **A biosample import names the retired biosample that holds its owner biosample id
  (#1113).** A retired biosample keeps its owner biosample id in the study, and a bulk
  row or a single import reusing that id was already refused, with the same message as
  for a live biosample. The 409 now names the retired biosample's `QB` handle and says
  to ask a system_admin to un-retire it, or to change the owner biosample id.
- **Preflight presubmit warns about every retired control it names (#1113).** It
  warned only when the retired control lacked a link to a study the preflight names, so
  one already linked to every such study passed without a word. Each retired control
  now gets one warning, naming any studies it is not linked to and saying that the
  sequenced sample for its well will be refused until the biosample is un-retired.
