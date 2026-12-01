### Changed

- **A study whose default tier is `public` opens its data to every signed-in caller (#TBD).**
  - A caller with no grant on such a study now reads its data wherever a grantee at `viewer`
    would: the study-scoped biosample, sequenced-sample, pool and field reads and lookups, the
    biosample idx and sequenced-sample idx listings, the qc-check, sequence-range and SynDNA
    read-count reads, every read over an assembly run and the assembly export roster, and the
    pool alignment listings.
  - Every study a prep_sample is linked to must still admit the caller, through a grant or a
    public default. The mints then sign its data tickets as they do for a grantee: the
    alignment cohort mint and the assembly run mint (`bin_quality` included), along with
    definition-group resolve and the `QM`/`QP` handle mints (`POST /api/v1/exported-identifier`,
    `POST /api/v1/exported-processing`).
  - A cohort with a prep_sample linked to a study that admits the caller neither way is
    refused by the mints, and the discovery reads leave that prep_sample out.
  - `GET /api/v1/biosample/{biosample_idx}` admits a caller through any active link to a
    public-default study.
  - Every other write keeps its `member` or `admin` floor: field, metadata, link and
    field-exception writes.
  - `GET /api/v1/study`'s `min_tier` still filters on the caller's own tier, which a public
    default does not increase.
  - The rule is defined in `docs/architecture/data-model.md` ("Who reads a study's data").

### Fixed

- **A study's owner reads the global record of the biosamples linked to their study even with
  no grant row (#TBD).** `GET /api/v1/biosample/{biosample_idx}` answered 403 to an owner whose
  own `study_access` row had been revoked, for a biosample someone else owned, although
  ownership admits them to every other read of the study.
