### Changed

- **A study whose default tier is `public` opens its data to every signed-in caller (#TBD).**
  - A caller with no grant on such a study now reads its data wherever a grantee at `viewer`
    would: the study-scoped biosample, sequenced-sample, pool and field reads and lookups, the
    biosample idx and sequenced-sample idx listings, the qc-check, sequence-range and SynDNA
    read-count reads, every read over an assembly run and the assembly export roster, and the
    pool alignment listings.
  - They can also mint every data ticket for prep_samples whose linked studies are all
    public-default: the alignment cohort mint and the assembly run mint (`bin_quality`
    included), along with definition-group resolve and the `QM`/`QP` handle mints
    (`POST /api/v1/exported-identifier`, `POST /api/v1/exported-processing`).
  - `GET /api/v1/biosample/{biosample_idx}` admits a caller through any active link to a
    public-default study.
  - A public default admits no write: field, metadata, link and field-exception writes keep
    their `member` or `admin` floor.
  - A prep_sample linked to several studies still needs every one of them to admit the
    caller. A cohort that mixes a public and a private study is refused by the mints, and the
    discovery reads leave its private samples out.
  - `GET /api/v1/study`'s `min_tier` still filters on the caller's own tier, which a public
    default does not raise.
  - The rule is defined in `docs/architecture/data-model.md` ("Who reads a study's data").
