### Removed

- **The three deprecated lookup routes and six alias model names (#1040).**
  `POST /api/v1/study/lookup-by-accession`, `POST /api/v1/biosample/lookup-by-accession` and
  `POST /api/v1/biosample/lookup-by-matrix-tube-id` are no longer served (a POST to them
  answers 405). `POST /api/v1/study/lookup` and `POST /api/v1/biosample/lookup` replace them:
  the values go in `values` (not `accessions` or `matrix_tube_ids`), and `key` names the
  column, which `accession_field` named before (`{"key": "bioproject_accession", "values":
  [...]}`); for the tube route it is `matrix_tube_id`. `"return_key": "idx"` maps each value
  to an idx as the old routes did, since the default is `export_entity_id`.
  `qiita_common.models` no longer exports `StudyLookupByAccessionResponse`,
  `BiosampleLookupByAccessionResponse`, `BiosampleLookupByMatrixTubeIdResponse` and
  `SequencingRunLookupByInstrumentRunIdResponse`
  (each was `NaturalKeyLookupResponse`), `RosterProblem` (was `RequestItemProblem`) or
  `RosterResolveFailure` (was `AllOrNothingFailure`), nor the three removed routes' request
  models. `POST /api/v1/sequencing-run/lookup-by-instrument-run-id` stays.
