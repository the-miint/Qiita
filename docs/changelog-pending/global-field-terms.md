### Added

- **`qiita biosample list-terms --field <internal_name>` prints the values that a
  terminology-typed global field accepts (#TBD).** It reads
  `GET /biosample-global-field/{internal_name}/term`, which returns each term as its
  `term_id` (the value as written in a metadata file), `label` and `is_obsolete`, in byte
  order of `term_id`. Obsolete terms are listed, since an import accepts them.
  `qiita biosample list-terms --field qiita_sample_type` lists the values that
  `qiita sample type` accepts. `qiita prep-sample list-terms` and
  `GET /prep-sample-global-field/{internal_name}/term` do the same for prep_sample global
  fields. An unknown field is a 404. A field whose terms cannot be listed is a 409 whose
  `detail.reason` says why: `no_terminology`, or `too_many_terms` for a terminology over
  20,000 terms, such as a full NCBI Taxonomy load. Each route needs the entity's read scope
  and no study access.
