### Added

- **A preflight can be prepared for submission through the API:
  `POST /api/v1/biosample/presubmit-preflight` (#N).** A wet_lab_admin holding
  `biosample:write`, `study:read` and `study:write` sends a kl-run-preflight
  preflight, base64-encoded in JSON. In one transaction, each control whose
  identifiers name an existing, unretired biosample has that biosample linked to
  the studies of the control's projects; each control named by nothing, or only
  by a tube id that no biosample has, gets a new biosample built from its
  sample_type's template, carrying a `control_source` that records the uploaded
  file's SHA-256 and the control's locator (its input_sample_idx, run and plate),
  and a generated UUID as its owner biosample id, in a study field
  `constructed_sample_name` that is added to the primary study on first use;
  and each standard input sample is checked to name an existing biosample. The
  response returns the preflight with the new biosamples' export ids written in,
  plus warnings for input samples flagged do-not-use and for studies a retired
  control biosample was not linked to. When any input sample or project cannot be
  resolved, nothing is written and the route answers 422 listing every problem.
  Only negative controls with a template (only `extraction_blank` has one) are
  supported, and two such controls sharing a tube id are reported as problems. An
  opt-in `check_legacy_sample_name` finds a standard input sample that has no
  biosample identifier by its sample_name; that lookup is a legacy fallback whose
  use is discouraged.
- **`qiita run-preflight presubmit PREFLIGHT --output PATH
  [--check-legacy-sample-name]` (#N)** sends a preflight file to that route,
  writes the returned preflight to `--output`, and prints the output path and the
  warnings as JSON. When `--output` already exists, names the input file, or is in
  a directory it cannot write into, it exits with an error naming the path and
  sends nothing. It lists every problem on a 422, says when the preflight is larger
  than the server accepts, and prints the returned preflight base64-encoded if
  writing `--output` fails after the server has made its changes.
- **A `control_source` global biosample field (#N),** readable at the admin tier
  only, recording which uploaded preflight and input sample a control biosample was
  created for.
