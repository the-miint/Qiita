# Data Model

## Identifier Hierarchy

All identifiers are uint64, minted exclusively by the control plane. The data plane treats all identifiers as opaque integers.

- **`study_idx`** — unique identifier for a study. A study is a logical collection of biosamples and prep_samples — both linked **many-to-many** (a biosample or prep_sample can belong to several studies; a study includes many of each), including meta-analyses that group `prep_sample_idx` values from other studies without uploading new data. The junction tables are `biosample_to_study` and `prep_sample_to_study`.
- **`biosample_idx`** — unique identifier for a physical sample (table `biosample`). (Note that **sample** is an ambiguous term and therefore is NOT used to represent any entity in the data model.) A biosample can appear across multiple studies via `biosample_to_study`.
- **`prep_protocol_idx`** — identifies a lab preparation procedure (amplicon, shotgun, …). **Warning: The prep_protocol_idx is not linked to any explicit `prep` entity nor is it intended to be. The token `prep_idx` survives as a vestigial `work_ticket` scope tuple `(study_idx, prep_idx)` with no backing table (see [Work Ticket Lifecycle](processing.md#work-ticket-lifecycle)).  This is a design issue that must be clarified by the system designers before building on it in any way.**  *preparation* is an ambiguous term and therefore is NOT used to represent any entity in the data model.
- **`prep_sample_idx`** — a specific instance of a specific biosample prepared under a specific protocol; the finest-grained unit of raw input data and the supertype of the downstream-measurement hierarchy. Each prep_sample has exactly one parent biosample (`prep_sample.biosample_idx`); a biosample may yield multiple prep_samples (technical or biological replicates), and a prep_sample may appear in many studies (e.g. shared extraction plate controls) via the many-to-many `prep_sample_to_study` table.
- **`processing_idx`** — unique identifier for a processing method: a specific `(workflow_name, workflow_version, parameter_set)` combination. Immutable once created. Reusable across prep_samples and studies. Opaque integer in the data plane; detail lives in the control plane `processing_methods` table.
- **`processed_prep_sample_idx`** — unique identifier for the result of applying a `processing_idx` to a `prep_sample_idx`. Minted by the control plane before job submission. Processing cannot create new prep samples — all `processed_prep_sample_idx` values for a job are pre-assigned from the known `prep_sample_idx` set in the submission.

Reference identifiers form a parallel hierarchy for reference databases:

- **`reference_idx`** — unique identifier for a specific `(name, version)` pair of a reference database (e.g., "Greengenes2 2024.09", "WoL3 v1.0"). A reference is a curated, versioned collection of features. The `kind` field distinguishes sequence references from taxonomy authorities. Minted by the control plane.
- **`genome_idx`** — logical entity that spans references, representing a single genome regardless of which reference collections include it (e.g., "E. coli K-12 GCF_000005845"). Not all features are genomes — `genome_idx` is nullable for features like full-length 16S records or ASVs. Carries provenance: `source` (genbank, refseq, collaborator, qiita) and `source_id` (external accession when applicable, e.g., a GenBank or RefSeq accession). Minted by the control plane.
- **`feature_idx`** — unique identifier for a specific sequence, deduplicated by MD5 hash: identical bytes always resolve to the same `feature_idx`. One genome has one or more features (contigs, chromosomes). Features are the unit of coordinate space — alignments and annotations use positions relative to a `feature_idx`. Minted by the control plane; sequence data stored in the data plane.

`feature_idx` is the bridge between sample processing results (alignment detail, counts) and reference data (sequences, taxonomy, annotations, phylogeny). Alignment output contains `feature_idx` but not `reference_idx` — reference scoping is a query-time join against `reference_membership`.

Raw-read identifiers extend the prep_sample hierarchy:

- **`sequence_idx`** — globally-unique bigint identifying a single raw read stored in the data plane. Minted by the control plane in contiguous ranges of caller-specified size via `POST /api/v1/sequence-range`, recorded in `qiita.sequence_range` (1:1 with `prep_sample_idx`, kind-pinned to `processing_kind='sequenced'` via composite FK), and never recycled — a deleted range's `sequence_idx` values stay consumed in `qiita.sequence_idx_seq`. The endpoint is service-account-only (`sequence_range:mint` scope); the compute orchestrator obtains a range before writing raw-read Parquet to the data plane.

## Legacy import reserved range — study, prep_sample and sequenced_pool

The live deployment partitions `study.idx`, `prep_sample.idx` and `sequenced_pool.idx` into two non-overlapping bands:

- **`[1, 25000)`** — reserved for rows carried over from the previous Qiita installation, which keep their original integer identifiers and are inserted with `OVERRIDING SYSTEM VALUE` (all three columns are `GENERATED ALWAYS AS IDENTITY`).
- **`[25000, ...)`** — every new row minted on this deployment.

Schema migrations fast-forward the implicit identity sequences for `qiita.study.idx`, `qiita.prep_sample.idx` and `qiita.sequenced_pool.idx` past the reserved block; existing rows in `[1, 25000)` are untouched. The threshold itself is pinned on each column in the Postgres catalog via `COMMENT ON COLUMN`, so `\d+ qiita.study`, `\d+ qiita.prep_sample` and `\d+ qiita.sequenced_pool` surface the invariant without consulting the migration history. The bump is one-way: the down steps of the migrations that made it drop their column comments and leave the sequences where they are, because rewinding a sequence would reissue ids already minted.

A study enters the reserved band through `POST /api/v1/study` with an explicit `study_idx` (`qiita study create --study-idx`), and a sequenced_pool through `POST /api/v1/sequencing-run/{sequencing_run_idx}/sequenced-pool` with an explicit `sequenced_pool_idx` (`qiita sequenced-pool create`, `submit-bcl-convert` or `submit-golay-demux` with `--sequenced-pool-idx`); only a system_admin may send either. The ceiling the API checks against is `LEGACY_IDX_RESERVED_CEILING` in `qiita_common.models.study`. No path writes an explicit `prep_sample.idx`.

The reservation is intentionally scoped to `study` and `prep_sample` — those are the identifiers legacy callers will continue to quote — and `sequenced_pool`, the closest analog of a legacy prep, so legacy preps can migrate into pools under their ids. Adjacent rows (`biosample`, `sequenced_sample`, `sequencing_run`, `prep_protocol`, the per-row `*_metadata` / `*_field_exception` tables, references) receive freshly-minted identifiers during the legacy import rather than preserving their originals, so their identity sequences are left on the default start.

## Processing Methods

`processing_idx` detail lives in the control plane `processing_methods` table:

| Column | Type | Notes |
|---|---|---|
| `processing_idx` | uint64 PK | |
| `workflow_name` | text | |
| `workflow_version` | text | |
| `parameters_hash` | text | SHA-256 of canonical JSON parameters; deduplication key |
| `parameters_jsonb` | jsonb | full parameter set |
| `created_at` | timestamp | |
| `created_by` | text | |

Two submissions with identical `(workflow_name, workflow_version, parameters)` resolve to the same `processing_idx` via `parameters_hash` — the control plane upserts on this key rather than minting a duplicate.

## Identifier Columns in Parquet

All result Parquet files must include these columns, in this order, and be sorted by them:

```
prep_sample_idx  processing_idx  processed_prep_sample_idx
```

Neither `study_idx` nor `biosample_idx` is embedded: a prep_sample maps to studies **many-to-many** (so files are never keyed by `study_idx` — see [Data Storage](storage.md#data-storage)), and its parent `biosample_idx` is a single-FK lookup; both are recovered at query time via control-plane joins (`prep_sample_to_study`, `prep_sample.biosample_idx`) rather than duplicated into every row.

This sort order provides two compounding layers of query optimization:

- **DuckLake catalog** (`ducklake_file_column_stats`): min/max per column per file stored in Postgres. Any query filtering on identifier columns prunes whole files before DuckLake opens anything.
- **Parquet row group statistics**: sorted data produces tight, non-overlapping min/max ranges per row group — predicate pushdown skips row groups with zero false positives for point lookups and range scans. Without sorting, row group ranges overlap and pushdown degrades to near-useless for selective queries.

The sort is enforced in the reduce step (see Compute Orchestrator), so it is consistent regardless of what the map phase produces.

Alignment and count result tables extend this base sort with reference columns. Alignment detail Parquet uses the sort order `(prep_sample_idx, processing_idx, processed_prep_sample_idx, feature_idx, position)` — the trailing `feature_idx, position` exploits genome locality so that reads hitting the same region of the same feature are physically adjacent. Count/aggregation Parquet uses `(..., feature_idx)` without `position`. Crucially, these tables contain `feature_idx` but **not** `reference_idx` — this means alignment and count data do not need to be recomputed when a feature is added to or removed from a reference version. Scoping results to a specific reference version is a query-time join against the `reference_membership` table.

## Biosample and Prep Sample Metadata

Sample metadata — descriptive attributes of physical biosamples (specimen type, collection site, host age, treatment status, environmental parameters, etc.) or of lab-prepared prep samples (elution volume, sequencing indexes, etc.) — lives exclusively in the control plane (Postgres app DB). It does not exist in the data plane.

Reasons:
- Metadata is structured relational data tightly coupled to the identifier model already in the control plane
- Schema validation against BioSample / MIMARKS compliance requirements is enforced at insert time
- Metadata and processed measurement data have different update semantics — a metadata correction (e.g., fixing a mislabeled collection site) does not invalidate or require reprocessing of any Parquet files in the data plane
- Access control decisions are already made in the control plane; metadata-driven filtering is a natural extension of the same authorization layer

**Search pattern:** the control plane exposes search and filter endpoints over metadata. A client submits a query (e.g., "fecal samples from antibiotic-naive subjects in study X"), receives the authorized set of `prep_sample_idx` (or `processed_prep_sample_idx`) identifiers matching the criteria, and uses those IDs directly against the data plane. The control plane search is the access control gate — clients only receive IDs they are authorized to access. The data plane never evaluates metadata; it serves measurements for the requested IDs, relying on the sorted Parquet structure and DuckLake column statistics for efficient lookup.

### Global vs. study-local fields and multi-alias linkage

Every metadata *value* — for a biosample or a prep_sample — is stored attached to a **study-local field** row (`biosample_study_field` / `prep_sample_study_field`); the EAV row's `*_study_field_idx` FK is mandatory, so there is no other way in. A *field* (note, not value) is **global** when its study-local row links to a **global field** (`biosample_global_field` / `prep_sample_global_field`) through the `*_global_field_idx` FK (and inherits `data_type` / `required` / `terminology` / `tier` from the global field and may override only `display_name` and `description`, while a purely study-local field leaves that FK null and owns its own `data_type` / `required` / `terminology` / `tier` / `unique_in_study`). The *value* (EAV row) carries a trigger-maintained `global_field_idx`, denormalized from the linked global field, so "every value for global field G" is a single indexed predicate regardless of which study-local field routed it. It carries a trigger-maintained `unique_in_study` for the same reason: the partial unique indexes that make a field's values distinct within its study are predicates on the value row, and a predicate cannot reach the field table. Each global-field table enforces `UNIQUE (display_name)` (alongside the existing `internal_name` uniqueness), so a global concept has exactly one canonical user-facing label — matching the per-study `display_name` uniqueness already on study-local fields.

**Why not allow non-unique global `display_name`s?** The pressure to allow them is real: the global-field table spans every study, so demand for several fields named, say, "disease state" is high. They are forbidden anyway, for two reasons. First, a read of all global metadata across a large sample set would emit two columns with the same name and different contents, leaving the consumer no way to tell them apart. Second, `display_name` is already unique per study for study-local fields, so a looser rule for global fields is an inconsistency in exactly the surface users read and search by — `display_name` is the label that reaches any output.

Note that **multiple study-local fields in one study may link to the same global field and this is intended.** For example, two contributors to one study can arrive with distinct sets of biosamples that carry different column names for the same global concept (say "host age" and "host age in years"); each becomes its own study-local field, with its own `display_name`, and both linked to the `host_age` global field. EAVs for a given contributor-provided study-local field are populated only for that contributor's biosamples. A whole-study read for host age is `WHERE global_field_idx = host_age`, which reunites the aliases under the global field's canonical label and ignores which study-local field each value came through.

**What a metadata read is keyed on.** A globally-linked value reads back under its global field's `internal_name`; a purely study-local value reads back under its study-local `display_name`. A client that wrote a value keyed on a display_name therefore cannot assume it reads back under that key — each per-field write result reports the `internal_name` the value will read under, and null when the write resolved to a purely-local field. The `display_name` still travels alongside every global value as its canonical label.

The guardrail that keeps this coherent is the uniqueness on globally-linked values — `biosample_metadata_one_value_per_global_field` / `prep_sample_metadata_one_value_per_global_field`, `UNIQUE (entity_idx, global_field_idx)` — which forbids a *single* entity from carrying two values for one global field while permitting the disjoint-coverage aliasing above. It is deliberately keyed per entity, **not** per study: a `UNIQUE (study_idx, global_field_idx)` would forbid disjoint aliasing and must not be added. Consistent with this, resolving a column to a global field is keyed on `display_name` by default, or on the global field's `internal_name` when the caller sets `global_internal_names`. A globally-linked write then get-or-creates the study-local row it needs on `(study_idx, display_name)` — a new label mints a new alias, a matching label reuses the existing one — using the global field's own `display_name` when the caller keyed by `internal_name`, since the key it sent is not a label. Neither the import nor the metadata-write path creates a global field or a purely-local one: a key matching no existing field is rejected, and minting a field is the study-local field-create route's job.

A study-local field's global link may be **added** (a local→global upgrade propagates the link onto the field's existing values, gated by the per-entity uniqueness index, and requires `unique_in_study` to be false, since only a purely-local field may carry that policy) but never **rebound** to a different global field, nor **unlinked** while values exist; the propagate trigger rejects both, and the correct move is to create a new study-local field. Via the wire, only a purely-local **text** field may carry `unique_in_study`, text being the data type whose values straightforwardly keep a single spelling; `UNIQUE_IN_STUDY_DATA_TYPES` in `qiita-common` carries this limit; the eligibility CHECK in the schema is deliberately wider than it, to allow room for growth if needed. A value stored through such a field is changed only by an `UPDATE` of the metadata row's `value_text`, never through the API, which refuses the rewrite so a study's own name for a sample cannot be handed to a different one. That `UPDATE` is still policed by everything governing a normal write -- the field-contract, retired-link, and publication-lock triggers, and the per-study uniqueness index -- so it fails rather than corrupts when the new value is already taken or the sample is published. No `lock_timeout` is involved; that is a requirement of the widen and of the policy propagation, not of a value write.

A purely-local field's `data_type` may be **widened to `text`**, and to nothing else: `qiita.widen_study_field_to_text` redeclares the field and moves every value stored through it into `value_text` in one transaction, so no value is left in a column the declaration no longer names. Narrowing is not expressible, a globally-linked field's type is the registry's rather than the study's, and `terminology` has no text form. Both the widen and a `unique_in_study` tightening lock the metadata table against concurrent writers for the caller's transaction, and refuse to run at all without a bounded `lock_timeout`; relaxing `unique_in_study` takes no lock, though no API path relaxes it -- the policy is declared through the REST interface and never withdrawn through it.

### Metadata visibility tiers

This section defines the rule. It supersedes the comment on the `qiita.tier`
type in the applied migration `20260501000006_study.sql`, which names only
system admins as reading every value, as the study-record rule below does.
Reads and writes of biosample and prep_sample metadata enforce it through
`qiita.biosample_metadata_visibility` / `qiita.prep_sample_metadata_visibility`,
which take the caller's tiers from `auth.guards.caller_metadata_tiers`; writes
also check field tiers through `qiita.metadata_field_tier`.

A caller may read a metadata value when their tier on **the value's study**
reaches **the value's required tier**.

**The value's required tier** is the most restrictive of what applies to it:

- **Field tier** (`qiita.metadata_field_tier`) — for a globally-linked field,
  `*_global_field.default_tier`; for a purely study-local field, its
  `*_study_field.tier_override`, or the study's `default_tier` when that is
  NULL. A linked study-local row always leaves `tier_override` NULL, so the
  global field's tier is the one that applies.
- **Field exception** — a `*_field_exception` row increases the required
  tier of one `(entity, field)` value, for a field that is broadly visible
  where one entity's value must not be, e.g. a free-text field into which one
  submitter entered PII. The required tier is the greater of the field tier and
  the exception's `tier_override`, so an exception only ever restricts. It is
  keyed on `global_field_idx` for a globally-linked value, so it follows the
  value into every study, or on `*_study_field_idx` for a purely-local one. A
  value matches an exception keyed on its global field or on the study-local
  field that it was written through, so one keyed on the local field still applies
  after that field is linked; one keyed on another study's alias of the same
  global field does not. `qiita.metadata_required_tier` combines these two.
  An admin on the study, or a wet_lab_admin+ role, sets, reads and clears an
  exception through `/study/{S}/biosample/{B}/field-exception/{F}` and its
  sequenced-sample twin (`routes._field_exception`).
  - On a value that another study wrote into a global field, the caller also
    needs admin on that study.
  - An exception is refused on a globally-linked field that holds no value on
    that biosample or prep_sample yet, and at or below the field's tier, where
    it restricts nothing.
  - Replacing or clearing one needs the If-Match that its read returned.
  - An exception cannot sit on a `unique_in_study` field, and `unique_in_study`
    cannot be declared over a field that exceptions key on; the database refuses
    both (migration `20261117000000_field_exception_excludes_unique_in_study.sql`
    says why).
- **Owner-biosample-id floor** — an owner-biosample-id value requires at least
  `member` (`repositories.biosample.OWNER_BIOSAMPLE_ID_TIER_OVERRIDE`), whatever
  its field's tier, so a study that declared the field lower before its first
  import does not expose the owner's names.

**The value's study** is the study of the study-local field that the value was
written through. For a globally-linked value, that is the study that wrote it
first: the entity has one value per global field, and no other study can
overwrite it. A caller reading an entity through study B therefore sees a
global value that study A wrote only if their tier on A reaches it.

**The caller's tier on a study** is `admin` for the study's owner, otherwise
their `qiita.study_access` row, otherwise `public`. A wet_lab_admin or
system_admin reads at `admin` on every study (`auth.guards.METADATA_BYPASS_ROLE`);
an anonymous caller reads at `public` everywhere. Owning a biosample confers no
tier: it admits the owner to `GET /biosample/{idx}`, but they read a value at
`public` unless they own, or hold a grant on, the study that wrote it.

**A hidden value is absent**, not marked: a read omits its key, and anything
that counts values counts only the visible ones. A lookup by a unique-in-study
value hidden from the caller answers as one matching nothing does, so it cannot
confirm the value. The owner-biosample-id is the standing example: a
viewer of the study does not see it.

**Timestamps describe the response.** A read's `last_metadata_change_at` is the
latest change among the values it returns
(`_sample_helpers.fetch_visible_metadata_last_change`), not the entity's own
column, which moves on every write. The record's `updated_at` moves only with
the record's own columns, and the read's ETag is the later of the two
(`routes._helpers.representation_etag`). So no timestamp a caller reads shows
that a hidden value exists or when it changed.

Both `last_metadata_change_at` and the ETag are computed from the timestamps of
the values a response returns, so they do not always move when the response
changes:

- A change that writes no value, such as a field's tier, an exception or a
  grant, can change which values a read returns. It moves them only if it
  hides or reveals the most recently changed value.
- A value written by a transaction that started before the latest value's
  transaction carries the earlier time, even if it commits later, since
  `now()` is when a transaction started. So it may not move them either.

`PATCH /biosample/{idx}` and `PATCH /sequenced-sample/{idx}` check If-Match
against the ETag of the GET on the same path. A study-scoped read's ETag also
covers that study's local values, so it is not the If-Match for those PATCHes.

Every caller-facing metadata read selects from
`_sample_helpers.visible_metadata_source` and filters on its `visible` column.
Its value columns are also NULL on a hidden row, for a read that must return
every row. The study-scoped biosample and sequenced_sample reads admit any
caller that the study admits at `viewer` ([Who reads a study's
data](#who-reads-a-studys-data)); the visibility rule above decides which values
they carry. Readers that serve operators
rather than callers — the host-filter resolver, the host-taxon backfill, and
the system_admin owner-biosample-id export — read the tables directly.

**Writes are bounded by the same rule.** The study-scoped routes that write
biosample or prep_sample metadata, or create or edit a study-local field, admit
any caller with `member` tier or above on the study, or a wet_lab_admin+ role.
What such a caller may touch:

- **Fields.** A write naming a field whose field tier is above the caller's
  tier on the study is refused with 403, before anything is written or parsed
  (`_sample_helpers.preflight_sample_metadata`). A global field that the study
  has not linked yet is judged on its own tier.
- **Values.** Every value that a write would touch must be one that the caller
  can read once it is written, or the write is refused with 403 and no write
  persists (`_sample_helpers.write_resolved_metadata_entries`). The 403 names
  only field keys (`routes._helpers._raise_value_above_tier`). Before anything
  is written, a key is refused when the field's value on that biosample or
  prep_sample is hidden from the caller, or when a field exception on it
  is above the caller's tier, whether or not a value is stored yet
  (`_sample_helpers._fetch_keys_restricted_on_entity`). That covers another
  study's value in a global field, and a value stored through a
  `unique_in_study` field, whose collision answers would otherwise quote the
  value. The written values are checked again before commit, and a collision
  with a hidden value answers the same 403 under the same keys, both in
  `_sample_helpers.write_resolved_metadata_entries`.
- **Field definitions.** Setting `tier_override`, or changing `unique_in_study`
  or `data_type` on an existing field, requires `admin` on the study, whatever
  the body sets (`routes._helpers._ADMIN_ONLY_FIELD_ATTRIBUTES` says why). So
  does any edit of the field that holds the study's owner biosample ids
  (`routes._helpers._require_admin_to_edit_owner_sample_id_field`). A caller
  may create, link, or edit only a field whose field tier is within their own
  tier on the study.
- **Imports.** Creating a biosample or a prep_sample with its metadata requires
  `admin` on the study or a wet_lab_admin+ role
  (`_sample_helpers.require_tiers_read_every_value`).

**What a refused write can still reveal.**

- A global field holds one value per biosample or prep_sample, whichever linked
  study wrote it. A write into one that holds another study's value that the
  caller cannot read is refused rather than overwriting that value, so the
  refusal shows that a value is there.
- A tier that another transaction changes while a write runs, such as an admin
  setting a field's `tier_override`, can make the 403 name different keys
  depending on what the body sent. That is also the only way for a
  `unique_in_study` collision to meet a value that the caller cannot read.
- The exception routes answer 403 on a globally-linked value that another
  study wrote, which shows a study admin that some other study wrote a value
  there.

### Default tiers

**Global fields.** Every global field is `public`, the column default of both
global-field tables (`20260501000007_biosample_field.sql`,
`20260501000010_prep_protocol_prep_sample_field.sql`). A new global field takes
that default unless its migration names another tier.

| Global fields | Tier | Why |
|---|---|---|
| collection date; geographic location (country and/or sea, latitude, longitude) | `public` | ENA publishes them with every biosample that carries them, as legacy Qiita and redbiom did, and they are what people search for biosamples by. A study can increase the tier of single values with field exceptions, but not of a global field as a whole: a study-local field linked to a global field carries no `tier_override` (see **Field tier** above). Keeping a study non-public keeps these values from callers with no grant on it, though not from a caller who reads the same biosample through another study. Nothing in Qiita coarsens a value: one that must not be published has to be coarsened by its submitter before it reaches Qiita or ENA. |
| broad-scale environmental context, local environmental context, environmental medium, and their verbatim twins (`env_broad_scale`, `env_local_scale`, `env_medium`) | `public` | They describe the biosample's environment, not a person, and people search for biosamples by them. |
| taxon id, host taxon id, depth, qiita sample type | `public` | They name the organism, its host species (such as human, never an individual), and the biosample's depth and kind, and people search for biosamples by them. |
| prep_sample title, design description | `public` | ENA publishes them with the experiment. |

**Studies.**

- `qiita.study.default_tier` defaults to `member`: unless a study was created
  public, only its owner, the people it is shared with, and wet_lab_admin+ read
  its record. No route changes it after the study is created.
- Every study that an ENA import created is `public`, since ENA already
  publishes its data (`repositories.study.get_or_create_study_by_ena_accessions`;
  `20261120000000_ena_imported_studies_public.sql` set the ones created before
  it). A study that an import only matched by accession keeps its tier. The
  migration refuses while one of those studies holds a biosample or
  sequenced_sample that did not come from ENA: it was linked while the study was
  `member`, and nobody chose to publish it. An import creates its study public,
  so a biosample or sequenced_sample linked into it afterwards is published with
  it, as in any public study.
- On a `public` study, a purely-local field with no `tier_override` is public
  too, because its field tier falls through to the study's default; only the
  owner-biosample-id floor and field exceptions still apply. Making a study
  public therefore publishes its untiered local fields. On an ENA-imported
  study those include the `ena library *` fields and the unmapped ENA
  attributes, which ENA publishes already.

### Who reads a study's data

This is the definition of the read rule. `auth.guards._access_row_allows`
enforces it on every route gated on a study at `viewer`, and on
`GET /api/v1/biosample/{idx}` (below).

A caller may read a study's data — its biosamples and prep_samples, the reads
and results derived from them, and the data tickets that stream them — when
one of these holds:

- they own the study, or hold a `qiita.study_access` row at `viewer` or above;
- the study's `default_tier` is `public`. This admits every signed-in caller,
  grant or none. It does not admit an anonymous caller to a study's data: an
  anonymous caller reads only a public study's own record, in its public view
  (below).

A public default admits reads, and two kinds of mint that only name what a
caller reads: data tickets, and the `QM`/`QP` handles that name a published
table's prep_samples and processing (`POST /api/v1/exported-identifier`,
`POST /api/v1/exported-processing`) or a masked-read export's files
(`GET /api/v1/read-masked/export`). Every other write keeps its `member` or
`admin` floor. A
public default does not increase the caller's own tier on the study, which is
what `GET /api/v1/study`'s `min_tier` filters on. A role at or above a route's
bypass role reads every study.

A read or mint that names prep_samples outside a study's path (a cohort in the
request body, a prep_sample idx, a study named in the query, or the prep_samples
of a biosample, a pool or a run) admits a prep_sample when the rule holds on any
one study that it is still linked to
(`auth.guards.filter_prep_samples_caller_can_read`). A discovery
read leaves out a prep_sample that fails it, and a mint or a read of one
prep_sample refuses. A read under a study's path (`/api/v1/study/{idx}/…`)
decides on that study alone. Both rules admit a prep_sample linked to a study the
caller can read.

Access follows the prep_sample, not its biosample. A biosample in a public study
and a private one can have prep_samples linked to either: those linked to the
public study are readable by every signed-in caller, and one linked to the
private study alone only by that study's readers. Linking a prep_sample into
another study opens it to that study's readers. A link is made with the
prep_sample, by whichever path creates it, or later by
`POST /api/v1/study/{idx}/prep-sample/bulk-link`, whose gate says who may share an
existing prep_sample.

A biosample's global record (`GET /api/v1/biosample/{idx}`) is readable by its
owner, and through any one active link to a study whose data the caller may
read. Its study list (`GET /api/v1/biosample/{idx}/study/list`) admits the same
callers, and below the bypass role lists only the linked studies whose data the
caller may read.

### What a tier reads of a study's own record

This is the definition, and it supersedes, for the study's own record, the
comment on `qiita.study` in the applied migration `20260501000006_study.sql`
(an applied migration cannot be edited in place). It is enforced by
`auth.guards.study_record_view`; the `GET /api/v1/study` listing's query
repeats it for search (see `study_record_view`).

A caller's tier on a study is their `qiita.study_access` row (`admin` for the
study's owner, with or without a row), or `public` when they hold none. The
study's record has three views:

| View | Who | Fields |
|---|---|---|
| **full** | wet_lab_admin+ by role; the owner; a grant at or above the study's `default_tier` | every column of `StudyResponse`: title, alias, description, abstract, funding, notes, `extra_metadata`, accessions, submission state, the owner's traditional-knowledge answer with who gave it and when, owner / PI / creator idxs, tiers, timestamps |
| **summary** | any other grant: a tier below `default_tier` | `study_idx`, `export_entity_id`, title, alias, `bioproject_accession`, `ena_study_accession`, `default_tier`, `updated_at` |
| **public** | no grant on a `public`-default study, which only its default admits the caller to; an anonymous caller on a `public`-default study | `export_entity_id`, title, alias, description, abstract, funding, `bioproject_accession`, `ena_study_accession`, `default_tier` |

Any other signed-in caller gets nothing (403). An anonymous caller reads the
public view through `GET /api/v1/study/public` and `GET /api/v1/study/handle/{handle}`
only; a study that is not public answers them 404, as one that does not exist does
(`routes/study.py` `_unknown_study` says why). A signed-in caller whose token lacks
`study:read` reads a public study's public view by handle too. The summary is what lets someone a study was
shared with find it and recognize it, without the fields its tier does not
reach. The public view is what a reader outside the study sees of a public
study: what describes it, without its internal idxs, notes, extra metadata or
submission state. It also leaves out `updated_at`, which moves when a field it
leaves out changes. Its `GET /api/v1/study` row carries neither `study_idx` nor
`updated_at`, and its biosample study-list row carries no `study_idx`;
`export_entity_id` is the handle. Two places still return a
`study_idx` to such a caller: the listing's cursor, `next_after_study_idx`, and
`POST /api/v1/study/lookup`. The public list, `GET /api/v1/study/public`, returns
none: its rows are public views, and its cursor is the handle of a page's last
row. Its query keeps studies that are not public out of the page itself
(`repositories.study.fetch_study_list_candidates` says how), so they
neither fill a row nor move the cursor, and a cursor naming a study that is not
public answers as an unknown handle does.

Search follows the same line: a summary reader's `q` matches only the summary
fields, and a public-view reader's only the public view's fields. A study that
matches only in a field the caller cannot read is not listed, and the listing's
cursor does not pass over it (`repositories.study.fetch_study_list_candidates`
says why).

## Raw Data Fingerprint

A SHA-256 fingerprint of uploaded raw data is recorded per `prep_sample_idx` at upload time in the control plane. Its purpose is **upload-time duplicate detection only** — it is not the processing deduplication key:

- Warns users when uploaded data appears identical to an existing `prep_sample_idx`
- Surfaces accidental duplicate uploads before compute is wasted
- Provides the basis for storage deduplication (one physical file, multiple logical references) as a future optimization

## Processing Deduplication and Disallow-Without-Delete

The control plane gates all job submission on the current state of each `(prep_sample_idx, processing_idx)` pair. Before submitting any work:

- **COMPLETED**: disallow — require explicit DELETE before resubmission
- **PENDING, QUEUED, or PROCESSING**: disallow — work is already in flight; submitting again would produce duplicate compute for the same result
- **FAILED** or absent: allow submission

This check applies at both the work ticket level (is there an active ticket for this prep + processing combination?) and the individual sample level (does any `prep_sample_idx` in the request already have a result in a non-terminal state?), preventing both whole-prep and partial duplicate submissions.

Since DuckLake does not support explicit constraints (no unique constraints, no foreign keys at the DuckLake level), the data plane is intended to assert identifier integrity programmatically. **These checks are planned, not yet built** — `processed_prep_sample_idx` and the processing-results tables it keys are part of the processing hierarchy that has not been implemented (`register_files` performs path-safety and existence checks, the replace-by-key pass described below, and the same-ticket `read` replace after it; no startup scan runs today):

- **At registration** *(planned)*: before `ducklake_add_data_files`, verify the Parquet file's `processed_prep_sample_idx` values are a subset of the expected set provided by the control plane, and that no value from the file already exists in the catalog for this `(prep_sample_idx, processing_idx)` combination.
- **At service startup** *(planned)*: scan the DuckLake catalog to verify no `processed_prep_sample_idx` appears in multiple active files for the same `(prep_sample_idx, processing_idx)`. Violations logged as critical errors; affected combinations blocked from serving until reconciled.

A *different* integrity rule, on a different set of tables, **is** enforced at registration today — the two are unrelated, and the one below is built. `feature_idx` is minted from the canonical sequence hash, so identical bytes carry one feature across every producer, and the writer of a staging Parquet (a native compute job) has no DuckLake access to anti-join against — two references sharing a sequence, or two assembly runs producing the same contig, each emit that feature's rows in full. `register_files` therefore **replaces** `reference_sequences`, `reference_sequence_chunks`, `assembled_sequence`, and `assembled_sequence_chunks` on `feature_idx`: the keys the incoming Parquet carries are deleted from the lake in the same transaction, ahead of every `ducklake_add_data_files`, so a second load converges rather than accumulating a copy whose only symptom is a `string_agg(chunk_data, '' ORDER BY chunk_index)` twice as long as `sequence_length_bp`. `amplicon_sequence` is keyed on `feature_idx` too, but keeps the row it already holds (unless that row has no sequence) and adds only new features. `assembly_membership` / `bin_quality`, `amplicon_membership`, `sylph_profile` and the six `myloasm_*` provenance tables are replaced too, on the composite `(prep_sample_idx, processing_idx)` — a re-run resolving to the same `processing_idx` supersedes that prep_sample's rows for that run instead of leaving both runs under one identity. `REPLACE_KEY_TABLES` in `qiita-data-plane/src/flight_service/registration.rs` is the registry and carries the admission conditions — including why the newest load's strand wins; `KEEP_STORED_TABLE` beside it says why `amplicon_sequence` keeps the stored one. Writers of those tables are ordered by a Postgres advisory lock (`qiita-data-plane/src/lake_locks.rs` carries why and how), and a writer that loses a COMMIT anyway retries its own transaction rather than failing the ticket.

`read` follows its own rule: `register_files` **replaces** the `read` rows a work ticket registered before for the prep_samples it registers again, in the same transaction, and leaves rows other tickets registered as they are. `register_files` carries why.
