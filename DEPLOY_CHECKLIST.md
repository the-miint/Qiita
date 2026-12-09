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

_None yet._

### 4. Deploy

_None yet._

### 5. Verify

- `[admin]` (#TBD) The staged miint has `read_ncbi_sra_sequences`, which `download-ena-study` now reads SRA runs with (mirror build `6f8c746c48` or later; the deploy restages when the mirror build changed). Prints `(1,)`:
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; cd /tmp && /opt/qiita/control-plane/.venv/bin/python -c "from qiita_control_plane.miint import connect_with_miint_staged; print(connect_with_miint_staged().execute(\"SELECT count(*) FROM duckdb_functions() WHERE function_name = '"'"'read_ncbi_sra_sequences'"'"'\").fetchone())"'
  ```

### 6. After the deploy verifies green

- `[operator]` (#985) EBV clean-up of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0, by `docs/runbooks/host-index-rebuild.md`: flag `chrEBV` and `HG02738#2#JBJXQK010000057.1` (step 2), `qiita reference derive-host` v1.1 (step 3), and verify it (step 4).
- `[operator]` (#985) Once the derived reference is `active`: repoint the human illumina profile at it (step 5); for each active mask naming the old builds, `qiita-admin host-filter-profile mask-successor` (step 6); then `qiita-admin output-equivalence open mask <old> <successor>` and `decide … --verdict similar`, citing the data check that found no stored reads affected (step 7). No re-mask and no deprecation.

### Notes (no host action)

- (#TBD) The long-read-assembly checkm SIF auto-rebuilds on deploy: it no longer stages qiita-common's `duckdb_miint.py`, and `residue_split.py` reads an empty refined bin with `read_fastx(allow_empty := true)`.
- (#TBD) `download-ena-study` 1.0.0 reads SRA runs by accession (`read_ncbi_sra_sequences`) instead of `read_sra` over a built URL; its YAML changed only in the description, and `actions sync` picks that up.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)
