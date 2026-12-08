### Removed

- **The three deprecated lookup routes and six alias model names (#TBD).**
  `POST /api/v1/study/lookup-by-accession`, `POST /api/v1/biosample/lookup-by-accession` and
  `POST /api/v1/biosample/lookup-by-matrix-tube-id` are no longer served; `POST
  /api/v1/study/lookup` and `POST /api/v1/biosample/lookup` replace them, with the same
  `resolved` / `missing` response. `qiita_common.models` no longer exports
  `StudyLookupByAccessionResponse`, `BiosampleLookupByAccessionResponse`,
  `BiosampleLookupByMatrixTubeIdResponse` and `SequencingRunLookupByInstrumentRunIdResponse`
  (each was `NaturalKeyLookupResponse`), `RosterProblem` (was `RequestItemProblem`) or
  `RosterResolveFailure` (was `AllOrNothingFailure`), nor the three removed routes' request
  models. `POST /api/v1/sequencing-run/lookup-by-instrument-run-id` stays.
