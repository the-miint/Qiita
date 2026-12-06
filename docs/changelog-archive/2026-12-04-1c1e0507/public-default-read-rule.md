### Changed

- **A study whose default tier is `public` opens its data to every signed-in caller (#972).**
  - A caller with no grant on such a study now reads its data wherever a grantee at `viewer`
    would: the study-scoped biosample, sequenced-sample, pool and field reads and lookups, the
    biosample idx and sequenced-sample idx listings, the qc-check, sequence-range and SynDNA
    read-count reads, definition-group resolve, every read over an assembly run and the
    assembly export roster, and the pool alignment listings.
  - The same caller can mint the alignment cohort and assembly run DoGet tickets
    (`bin_quality` included) and the `QM`/`QP` handles (`POST /api/v1/exported-identifier`,
    `POST /api/v1/exported-processing`), and can request a feature table
    (`POST /api/v1/feature-table`), for prep_samples whose every linked study admits them. A study admits a caller who owns it, holds a grant at `viewer` or above, or reads it
    through its public default.
  - A cohort with a prep_sample linked to a study that does not admit the caller is refused by
    the mints, and the discovery reads leave that prep_sample out.
  - A read under a study's path (`/api/v1/study/{idx}/…`) decides on that study alone, as it
    already did for a grantee: through a public-default study, every signed-in caller can read
    the record of a prep_sample that is also linked to a study they cannot read.
  - `GET /api/v1/biosample/{biosample_idx}` admits a caller through any active link to a
    public-default study.
  - A public default admits no other write: field, metadata, link and field-exception writes
    keep their `member` or `admin` floor.
  - `GET /api/v1/study`'s `min_tier` still filters on the caller's own tier, which a public
    default does not increase.
  - The rule is defined in `docs/architecture/data-model.md` ("Who reads a study's data").

### Fixed

- **A study's owner reads the global record of the biosamples linked to their study even with
  no grant row (#972).** `GET /api/v1/biosample/{biosample_idx}` answered 403 to an owner whose
  own `study_access` row had been revoked, for a biosample someone else owned, although
  ownership admits them to every other read of the study.
