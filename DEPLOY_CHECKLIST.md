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

- `[operator]` (#1063) Run `make migrate` — adds `20261212000000_reference_index_sylph_type`: admits `sylph` in the `reference_index.index_type` CHECK. No out-of-band setup.
- `[operator]` (#1067) The same `make migrate` adds `20261213000000_sylph_sample`: the `qiita.sylph_sample` per-sample gate of the `sylph-profile` workflow. No out-of-band setup.

### 4. Deploy

_None yet._

### 5. Verify

- `[admin]` (#1063) The compute-readiness rows that verify-deploy prints (run by `sudo make redeploy`, or on its own as `sudo make verify-deploy QIITA_HOSTNAME=<fqdn>`) include `miint-sylph-build-fn=ok`: the staged miint has `sylph_index_create`, which `build-sylph-index` builds with. A `fail` there means restaging a miint build that has it: the mirror's linux build `aea6d05da4` has both `sylph_index_create` and `sylph_profile`; whether an earlier one does has not been checked.
- `[operator]` (#1063) `make verify-deploy`'s action list shows `build-sylph-index` 1.0.0.
- `[admin]` (#1067) The same compute-readiness rows include `miint-sylph-profile-fn=ok`: the staged miint has `sylph_profile`, which `sylph-profile` profiles with. A `fail` there means restaging a miint build that has it.
- `[operator]` (#1067) `make verify-deploy`'s action list shows `sylph-profile` 1.0.0.

### 6. After the deploy verifies green

- `[admin]` (#1063) Build WoL3's sylph database: `qiita ticket submit --action-id build-sylph-index --action-version 1.0.0 --scope-target-json '{"kind": "reference", "reference_idx": <WoL3>}'` (system_admin). It writes `PATH_DERIVED/references/<WoL3>/sylph/<work_ticket_idx>.syl2db` and a `reference_index` row of type `sylph`. Its memory and runtime on WoL3 are not measured; the step asks for 64 GB and 24 h, ceiling 256 GB and 48 h.
- `[admin]` (#1067) Once WoL3's sylph database is registered, profile one prep_sample whose mask has completed: `qiita ticket submit --action-id sylph-profile --action-version 1.0.0 --prep-sample-idx <P> --context-json '{"sylph_mask_idx": <M>, "sylph_reference_idx": <WoL3>}'`. The ticket ends `completed` with rows in the lake `sylph_profile` table, or `no_data` when sylph reports no genome. Its memory on WoL3 is not measured; the step asks for 40 GB, ceiling 128 GB.

### Notes (no host action)

- (#1067) `POST /api/v1/reference/{idx}/genome-map/doget` also accepts the service-only `ticket:doget`, as `POST …/ticket/doget` does, so the compute service account (provisioned with `ticket:doget`, not `reference:read`) can stream a genome map. `build-sylph-index` 1.0.0, not yet deployed, now streams the map itself and is changed in place.
- (#1067) `qiita-admin sylph-index remove --reference-idx N --reference-index-idx M` deletes a sylph database that is no longer the reference's current one, and its file.
- (#1040) `POST /api/v1/study/lookup-by-accession`, `POST /api/v1/biosample/lookup-by-accession`
  and `POST /api/v1/biosample/lookup-by-matrix-tube-id` are removed and answer 405. Clients move
  to `POST /api/v1/study/lookup` / `POST /api/v1/biosample/lookup`; the field mapping is in
  the #1040 changelog entry.
- (#1042) `GET /biosample/{biosample_idx}/study/list` admits any caller who may read the biosample and lists only the studies they may read (no `study_idx` where only a public default admits them); a retired biosample answers 404 to admins too. Both sample study lists add `export_entity_id`, `title` and `record_view` to each row.
- (#1062) `POST /sequencing-run/{R}/sequenced-pool/{P}/sequenced-sample` and `PATCH /sequenced-sample/{idx}` answer `422` to an `ena_run_accession` that is not a run accession (`SRR`/`ERR`/`DRR` followed by digits). Rows already stored are not touched.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)
