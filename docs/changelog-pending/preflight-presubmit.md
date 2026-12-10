### Added

- **A preflight can be prepared for submission through the API:
  `POST /api/v1/biosample/presubmit-preflight` (#N).** A wet_lab_admin with a
  complete profile, holding `biosample:write`, `study:read` and `study:write`,
  sends a kl-run-preflight preflight, base64-encoded in JSON. In one
  transaction, each control whose identifiers name an existing, unretired
  biosample has that biosample linked to the studies of the control's projects;
  each control named by nothing, or only by a tube id that no biosample has,
  gets a new biosample built from its sample_type's template, carrying a
  `control_source` that records the uploaded file's SHA-256 and the control's
  locator (its input_sample_idx, run and plate), and, as its owner biosample
  id, a UUID derived from that `control_source`, in a study field
  `constructed_sample_name` that is added to the primary study on first use;
  and each standard input sample is checked to name an existing biosample.
  Presubmitting the same bytes again reuses the biosample created for each
  control named by nothing, and writes its export id back, instead of creating
  another; of two presubmits of the same bytes at once, the one that would
  create such a control second answers 409, having written nothing. The
  response returns the preflight with the new biosamples' export ids written
  in, plus warnings for input samples flagged
  do-not-use, for studies a retired control biosample was not linked to, and for
  studies whose link to a control biosample is retired and was left so. When
  any input sample or project cannot be resolved, nothing is written and the
  route answers 422 listing every problem. Only negative controls with a
  template (only `extraction_blank` has one) are supported, and two such
  controls sharing a tube id are reported as problems. An opt-in
  `check_legacy_sample_name` finds a standard input sample that has no biosample
  identifier by its sample_name; that lookup is a legacy fallback whose use is
  discouraged.
- **`qiita run-preflight presubmit PREFLIGHT --output PATH
  [--check-legacy-sample-name]` (#N)** sends a preflight file to that route,
  writes the returned preflight to `--output`, and prints the output path and the
  warnings as JSON. When the preflight file is missing, a directory or empty, or
  `--output` already exists, names the input file, or is in a directory it cannot
  write into, it exits with an error naming the path and sends nothing. It lists
  every problem on a 422, says when the preflight is larger than the server
  accepts, and prints the returned preflight base64-encoded if writing `--output`
  fails after the server has made its changes.
- **`qiita run-preflight convert-legacy CSV --output PATH
  --project-study-export-id PROJECT_NAME=EXPORT_ID ...` (#N)** builds the
  preflight file for a legacy run, which has a legacy samplesheet CSV instead of
  a preflight file. The user runs it on that CSV and, with one
  `--project-study-export-id` flag per project, pairs each project's name as the
  CSV writes it with the export id of the project's study in Qiita. The command
  converts the CSV into a preflight file, sets each project's
  `study_export_entity_id` to the export id given for it, writes the file to
  `--output`, and prints the output path as JSON. It runs entirely on the user's
  machine and sends nothing to the server. When any project in the CSV is given
  no export id, or a flag names a project that is not in the CSV, the command
  lists every such project and writes no file. It replaces the Python snippet
  that the getting-started runbook used for this step.
- **A `control_source` global biosample field (#N),** readable at the admin tier
  only, recording which uploaded preflight and input sample a control biosample was
  created for.

### Fixed

- **`qiita biosample bulk-create` and `qiita biosample lookup` no longer tell the
  user to remove their input TSV (#N).** When `--output` named the same file as
  `--tsv-file`, both commands stopped before sending anything, but their message
  said the output "already exists; remove it or choose another --output", which
  advised deleting the input file. They now stop with "`--output <path>` is the
  input file; choose a new path", as `qiita run-preflight presubmit` and
  `qiita run-preflight convert-legacy` do.
- **`qiita biosample bulk-create` and `qiita biosample lookup` no longer
  overwrite or delete a file named like their output plus `.partial` (#N).**
  Both write their output to `<--output>.partial` and then rename it into place,
  and a file already at that path, the input TSV included, was overwritten, and
  deleted if the write then failed. They now stop before sending anything, with
  "`--output <path>`: `<path>.partial` already exists, and writing --output would
  replace it; choose another --output", and leave that file untouched.
