# Deploy checklist

Operator-facing deploy instructions — **not** a "what changed" log (that's the changelog, see [`CHANGELOG.md`](CHANGELOG.md); the git log is the authoritative record). `## Pending deploy` is the single consolidated checklist for the next deploy; past deploys are archived one file each under [`docs/deploy-archive/`](docs/deploy-archive/).

- **Deploying?** Follow [`docs/runbooks/redeploy.md`](docs/runbooks/redeploy.md) — it is the source of truth for the procedure (bucket order, `[admin]`/`[operator]` labels, the migration guard, archiving).
- **Adding to a PR?** Fold your operator steps into the `## Pending deploy` buckets with `/deploy-note`; don't add a standalone entry. The authoring rules are in CLAUDE.md ("Operator-facing changes").

Substitute your host's FQDN for the `qiita-miint.ucsd.edu` examples and `<scratch>` for the scratch root chosen at first deploy.

---

## Pending deploy

Everything merged but not yet deployed, folded in by each PR as it merges. Run buckets 1→6 in order; buckets 1–3 must precede the bucket-4 restart, and bucket 6 (irreversible cleanup — anything that burns the rollback path) must not run until bucket 5 is green. Each step carries its source `(#N)` tag.

### 1. Env vars — set BEFORE the deploy (most are `from_env()` fail-fast; a missing one keeps the unit down)

_None yet._

### 2. One-time host setup

_None yet._

### 3. Migrations

- `[operator]` (#985) Run `make migrate` — adds `20261206000000_host_contig_flag`, `20261206000001_reference_derivation` and `20261206000002_host_filter_profile_change`: three new, empty tables (contig flags, reference derivations with their flag snapshot, and the host-filter profile change history). No out-of-band setup; applies with the standard migrate step.

### 4. Deploy

_None yet._

### 5. Verify

- `[operator]` (#985) `make verify-deploy`'s action list shows `host-reference-derive` 1.0.0.

### 6. After the deploy verifies green

- `[operator]` (#985) EBV clean-up of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0, by `docs/runbooks/host-index-rebuild.md`: flag `chrEBV` and `HG02738#2#JBJXQK010000057.1` (step 2), `qiita reference derive-host` v1.1 (step 3), and verify it (step 4).
- `[operator]` (#985) Once the derived reference is `active`: repoint the human illumina profile at it (step 5); for each active mask naming the old builds, `qiita-admin host-filter-profile mask-successor` (step 6); then `qiita-admin output-equivalence open mask <old> <successor>` and `decide … --verdict similar`, citing the data check that found no stored reads affected (step 7). No re-mask and no deprecation.

### Notes (no host action)

- (#985) Host references: contigs can be flagged not-host (`qiita-admin reference host-contig-flag`), a host reference derived without them (`qiita reference derive-host`, the new `host-reference-derive` workflow, synced by the usual `qiita-admin actions sync`), a host-filter profile repointed through `qiita-admin host-filter-profile repoint` (PATCH `/host-filter-profile/{idx}`, `mask_definition:lifecycle`) rather than a SQL `UPDATE`, and an existing mask given its successor on the repointed builds without a submission (`qiita-admin host-filter-profile mask-successor`, POST `/mask-definition/{idx}/successor`, `mask_definition:lifecycle`). Procedure, including the EBV clean-up of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0: `docs/runbooks/host-index-rebuild.md`. No new scopes; the PAT that runs it needs `reference:read`, `reference:write`, `reference:exclusion:write` and `mask_definition:lifecycle`.
- (#985) `DELETE /reference/{idx}` now also refuses (`409`, even with `force`) a reference that a reference was derived from, that a host-filter profile points at, or that a profile's change history names.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)
