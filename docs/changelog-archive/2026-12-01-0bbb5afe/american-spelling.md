### Changed

- **The code and docs use American spelling (#952).** British forms (`behaviour`,
  `labelled`, `recognise`, `serialise`, …) are rewritten in comments, docs, test names
  and internal identifiers, including the feature-table relabel's `LABELED_*` names.
  No API field, CLI flag or output file name changes, and the work-ticket state stays
  `cancelled`. Three stored values change in place at the next actions sync, which
  rewrites `qiita.action.description` from the workflow YAML: the descriptions of
  `align-denovo` 1.0.0 (`linearised`), `bam-to-parquet` 1.0.0 (`analogue`) and
  `estimate-feature-table` 1.0.0 (`behaviour`). Left as written: applied migrations,
  the changelog and deploy archives, the files a container image's build hash covers
  (so no image rebuilds), and JEST's `labelled.nwk`, a file name the tool writes.
  `CLAUDE.md` now states the convention, and the reviewer agent flags a British
  identifier the way it flags British prose.
