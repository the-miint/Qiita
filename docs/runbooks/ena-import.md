# ENA study import (runbook)

**For:** an operator (wet_lab_admin or system_admin) importing one or more public
public INSDC studies' metadata and reads into Qiita. Read the *Scope and limits* section
before the first import on a new deploy — several boundaries here are hard limits,
not "not implemented yet."

Auth and the general CLI/API flow are **not** repeated here — see
[`getting-started.md`](getting-started.md), step 0. This runbook covers only what is
specific to importing from ENA.

## What an import does

A single admin-facing call kicks off a **batch**: a list of INSDC study accessions,
or run accessions (see
[Importing chosen runs](#importing-chosen-runs)). Each study in the batch is
processed independently, with bounded concurrency, in three phases. That bound is shared
by every batch running in the control plane at once, first come first served: a later
batch's studies are not admitted until every study of every batch submitted before
it has itself been admitted, so a busy batch can make a newly submitted one wait for it
to clear the gate first. Listed runs take one slot to be resolved and grouped by study,
then each study's runs queue again behind anything already waiting.

1. **Resolve** — the study's header, run list, and per-sample attributes are pulled
   from ENA (via the `duckdb-miint` `read_ena` / `read_ena_attributes` table
   functions).
   An ENA 5xx, 408 or 429, or a connection failure, is retried with backoff while the
   item stays `resolving`; after six hours of continuous outage on one ENA call the item
   fails naming the outage.
   A control-plane stop during an outage waits for the batch drain, up to 60 s; the item
   is then cancelled, stays `resolving`, and is re-driven when the control plane restarts.
2. **Register** — the resolved metadata is turned into Qiita rows: one `study`, one
   `biosample` per distinct ENA sample accession (de-duplicated **across studies** —
   two studies that share a sample converge on the same biosample row, never a
   duplicate), and one `sequenced_sample`/`prep_sample` per run. Runs are grouped by
   mapped platform into one `sequencing_run` per `(study, platform)` pair, and new
   runs go into a `sequenced_pool` on it — a multi-platform study yields more than one
   pool. Each run's ENA sample attributes are harmonized onto its biosample's metadata
   the first time that biosample is created (a re-import or a cross-study reuse does
   not re-harmonize). Each run also keeps ENA's four deposited `library_*` values as
   study-local `ena library strategy` / `ena library source` /
   `ena library selection` / `ena library layout` metadata on its prep_sample — new
   imports only, since runs imported before that writer existed are not backfilled,
   and a field ENA left blank writes no row.
3. **Submit** — one `download-ena-study` work ticket per pool holding the study's
   runs, scoped to that `sequenced_pool`. A pool whose ticket is in flight or finished
   reuses it; one with no ticket, or whose ticket failed or was cancelled, gets a new
   one. This is the ticket that actually pulls read bytes; registration itself never
   touches read data.

That gate ends at submit. The background dispatch each submitted ticket starts runs
past it under its own process-wide bound, the dispatch cap (`DISPATCH_MAX_INFLIGHT`,
retunable with `qiita-admin dispatch-cap`; see "Dispatch concurrency" under [Work
Ticket Lifecycle](../architecture/processing.md#work-ticket-lifecycle)), which covers
download workflows too. So a large import queues its downloads rather than pressuring
the control plane's connection pool. A ticket past the cap dispatches as
soon as a slot frees — nothing fails while it waits — and logs `queued behind the
dispatch cap` at INFO when it starts waiting, `dispatched after waiting` when it gets
one. The queue is a single FIFO shared by every dispatch path: ENA downloads, user-
submitted tickets, a redrive through `POST /work-ticket/{idx}/run`, and a restart's
re-attach all wait on the same slots, so as many hours-long downloads as the cap allows
can hold a user ticket until one finishes. Raising the cap is a joint decision with the
connection pool and `FANOUT_MAX_INFLIGHT`; the comment above `dispatch_cap_fits_pool`
in `qiita-control-plane/src/qiita_control_plane/dispatch.py` says what it is weighed
against.

A download ticket fetches **4** runs at once by default. `ENA_DOWNLOAD_RUN_CONCURRENCY`
(1-8, control-plane env, restart to change) sets it for every ticket an import batch
submits; a manually submitted `download-ena-study` ticket can carry `run_concurrency` in
its `action_context` instead, as can `ena_run_accessions` to download only those runs of the
pool; the job's start-up line on stderr shows the value in effect.
The batch stores the value in the ticket's `action_context`, so a changed value reaches
only tickets built after the restart: a `/run` redrive, an automatic retry, and a batch
reusing a pool's existing ticket keep the value the ticket was built with (4 if none). The
step's memory is a fixed allocation divided across the slots, so more concurrency means
less memory per run, and scratch disk grows with it:

| `run_concurrency` | GB per run at 56 GB | DuckDB threads reading ENA or sorting (total) | DuckDB threads reading SRA (total) |
|---|---|---|---|
| 1 | 52 | 2 | 4 |
| 4 (default) | 11 | 8 | 16 |
| 8 (max) | 4 | 16 | 32 |

A run read from SRA gets more DuckDB threads than one read from ENA or sorted; why, and
what it costs, is on `_SRA_DUCKDB_THREADS` in
`qiita-compute-orchestrator/src/qiita_compute_orchestrator/jobs/ingest_ena_reads.py`.
Worst-case connections to ENA are 8 dispatch slots times this value, so raise it by
measuring. Above 4 the step oversubscribes its 8 CPUs during sorts. Keep production at
4: 8 concurrent sorts at 4 GB per run is untested.
On the local backend all tickets share one executor, so the effective total is lower.

A download ticket's roster read also waits at most 90 s
(`POOL_LOCK_WAIT_TIMEOUT_S`) for an in-flight registration of the same
sequencing_run to commit, so a study of many hundreds of runs cannot fail the
read by holding that lock past the pool's default 10 s statement budget. A
download ticket that still fails there is FAILED/RETRIABLE: let the import
finish, then redrive it with `POST /work-ticket/{idx}/run` — the redrive re-runs
the download against the current roster; runs already stored are not fetched again.

### Importing chosen runs

Run accessions may be mixed with study accessions in one submit. The runs become a
single ungrouped item that the control plane resolves in the background and splits
into one item per study they belong to; each item then registers only its own listed
runs. The study is created or reused exactly as for a
whole-study import, so the same import-created-study guard applies.

- **Biosamples ENA has no record of.** A run whose biosample ENA never mirrored (some NCBI
  biosamples) still registers, with only its run-derived fields and no ENA sample attributes;
  each biosample for which ENA returned no sample attributes is logged as a warning.
  Attributes are harmonized only when a biosample is first created, so a later re-import does
  not fill them in if ENA mirrors them afterwards.

- **One unavailable run fails the whole item.** A run ENA does not return, or returns
  non-public, fails the ungrouped item with `run(s) unavailable at ENA: …` naming every
  such run, and nothing is registered or flagged. Fix the list and resubmit.
- **Alongside a whole-study import.** A whole-study import of the same study, earlier or
  later, skips the runs already present and registers the rest. A whole-study accession in the
  same batch that exactly matches a run's study absorbs those runs, so no item is
  duplicated. If every run is absorbed, the run-list item takes the absorbing items'
  download tickets, every pool's, and ends `done` or `failed` as they do; its study
  accession stays null. The match is on the exact string, so an `ERP…` whole-study item
  alongside runs whose study reads `PRJEB…` becomes two items for one study. Each run
  is still registered once, the same as with two concurrent batches.
- **Only its own pools are ticketed.** A per-study run-list item submits or reuses a
  download ticket only for pools holding its runs; re-import the whole study to retry
  other failed pools.
- **Only its own runs download.** New runs go into the newest pool without a covering
  ticket. The item's ticket is restricted to the listed runs, so a failed pool's other
  unread runs wait for a re-import of the whole study.

### Re-importing, and studies we created ourselves

Re-importing an accession is the supported way to pick up runs a bioproject gained
since the last import: runs already registered come back as `skipped_already_present`
and only the new ones are added. A download ticket reads its pool's run list once, when
it starts, so new runs never join a pool whose download is in flight or finished — they
go into a new pool with its own ticket, and the accession reports `done` only once every
pool's download has. A re-import is also how to retry a failed or cancelled download,
as is `POST /work-ticket/{idx}/run` on the pool's latest such ticket, which picks up runs
added since (a restricted ticket re-downloads only its listed runs, and skips, with a runner
warning, listed runs flagged or retired since; it fails only if none remain). `/run` is refused with
a 409 on an older ticket (the error names the newer one and its state), and on a failed
ticket that still has a live download job from before the failure, which holds the old
roster: cancel it by idx (`work_ticket_idxs`), which reaps the job and sets the ticket
`cancelled`, then `/run` it or re-import the study; either reads the pool's current roster.
A re-import does not retry the permanently failed runs of a `completed_partial` pool: they
keep reporting `download_failed`. It tickets the runs a completed download never read, and
those that failed `retriable` (the retries ran out): a new ticket for the same pool,
restricted to them; if every run of that ticket fails again it ends FAILED, not
`completed_partial`. A run that fails every time but is classed retriable (a file whose bytes do not
match the `fastq_md5` ENA publishes for it; check the run on the ENA Portal) is downloaded
again on each re-import. A run counts as downloaded once its minting ticket completed, so
a failed ticket that had already reserved a run's read numbering does not hide it from a
re-import; the new ticket stops at that run, naming the failed ticket, which `/run` re-drives.
If another import's restricted ticket is still live on a pool
the re-import needs, the item fails naming that ticket; re-import once it ends.
Nothing schedules a re-import or a redrive; each is an operator gesture. A native
`POST .../sequenced-sample` add to a pool whose download has already read (or is reading) its
roster is refused the same way, 409: create a new `sequenced_pool` on the run and submit
its own `download-ena-study` ticket instead. A `PATCH /sequenced-sample/{idx}` that
changes `ena_run_accession` is refused (409) in those states, when a failed ticket still
has a live download job, and once the sequenced_sample's reads have a `sequence_range`
(the download reuses them rather than fetching the new run); retire its prep_sample and
add the corrected run to a new `sequenced_pool` the same way.

A study that an import creates is `public`, so anyone, signed in or not, can list it
and read its public view, and every signed-in user can read its data; `docs/architecture/data-model.md` ("Default tiers")
says why.

An import will only add to a study **an import created**. A study Qiita created
natively and later deposited to ENA carries a `bioproject_accession` too, so
importing that accession would otherwise merge ENA-derived samples into curated
data. That case fails the accession with `not created by an ENA import`, before
anything is written. Deleting a batch (which cascades its items) discards the record
that the import created the study, so a later re-import of that accession is refused
as well.

An item that creates its study registers it in the same transaction, so when its
registration fails, or every run fails or none maps to a pool, nothing is committed: the
study, its owner grant and its pools are gone, and the item is `failed` with no
`study_idx` and a reason ending `the import-created study was rolled back`. Re-importing
creates the study afresh, under a new idx and `QS` handle. The rolled-back ones leave gaps
in both numberings. Concurrent imports of one accession take
turns: the second waits for the first to commit or roll back, and gives up after 90 s,
failing its item with `another import holds <accession>; gave up waiting 90s for it`.
A native `POST /study` or `PATCH /study/{idx}` naming the accession meanwhile waits 3 s, then
answers 409. If the import then rolls back, the same request succeeds.

An item whose reason ends `the study it named was deleted` is `failed` with no
`study_idx`: a system_admin deleted that study (`qiita study delete`), with its pools,
biosamples and `QS`/`QB` handles, and kept its sequencing runs. A re-import of the
accession takes the first-import path, since no study holds the accession any more
(`get_or_create_study_by_ena_accessions`), so it creates a study under a new idx and `QS`
handle. It reuses the kept sequencing run named `<accession>:<platform>`
(`insert_sequencing_run` returns the existing row), and puts the runs in the newest pool on it
that no download ticket covers, adding a pool when there is none.

An item whose reason ends `the empty study it named was deleted later` has no
`study_idx`: migration `20261207000000_delete_empty_ena_imported_studies` deleted the
empty study it named, which a failed first import had left, with its `QS` handle, grants
and study-local fields.
Re-import the accession to create the study afresh. The migration's view
`qiita.empty_ena_imported_study` defines such a study (what it checks is in the
migration's header) and should list none:

```sql
SELECT * FROM qiita.empty_ena_imported_study;
```

If it lists any, an import on an older build left them. The migration's `migrate:up`
block is idempotent; re-run it to delete them:

```bash
# [operator] in the checkout; DATABASE_URL set as in docs/runbooks/redeploy.md (migrate step)
cd ~/qiita-miint/qiita-control-plane
sed -n '/^-- migrate:up/,/^-- migrate:down/p' db/migrations/20261207000000_delete_empty_ena_imported_studies.sql | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
```

A study matched by either the incoming `bioproject_accession` or `ena_study_accession`
is reused, and is still subject to the import-created guard above. If the pair
identifies two different studies, or contradicts the accession the one study it
resolves to has on file, the accession fails instead of picking a winner. The stored
failure text is the raw contradiction, e.g. `bioproject_accession='PRJNA1',
ena_study_accession='ERP1': study 42 has bioproject_accession 'PRJNA2'` — it does not
say the import was refused. Fix the accession passed to the import, or the study's
recorded value, then re-import.

A failure in any one item — an unmappable platform, a resolver error, a database
conflict — is recorded on that item alone; it never aborts the batch or its
sibling items. Listed runs share one item until they are grouped by study, so one
unresolved run fails them all (see [Importing chosen runs](#importing-chosen-runs)).
Poll with `qiita ena-import-status IDX` to see each item's state and, on failure, the
reason. If a submit was interrupted or lost its response before you got the batch idx,
run the `qiita ena-import-list --mine --since TS` it prints; `TS` is a minute before the submit
started, to cover clock skew.

### Non-public studies and runs

ENA reports a `status` (`public` or `suppressed`) on every study and run; any other
value fails the accession loudly rather than being treated as public. A **suppressed
study** fails the whole accession before anything is written, naming its status
(`study PRJ... is suppressed`). A study with **no public runs at all** fails the same
way (`no public runs`), before the study is even resolved or created. Within an
otherwise-public study, an individual **suppressed run** is `excluded` — isolated from
its siblings exactly like an unmappable platform, carrying a `failure_reason` naming
its status (`run is suppressed`), and contributing no `biosample`/`prep_sample`/`sequenced_sample`
rows. When a pool was created (at least one run's platform mapped) but every run in
the item still ends up `excluded`, `unsupported` and/or `failed` — none reaches
`registered`/`skipped_already_present` — the item fails with "every run failed to
register", grouping those runs by reason (see *Metadata
harmonization* below); if no platform ever mapped, no pool
exists and the item instead fails with "no run mapped to a downloadable pool". When the
import created the study, either reason ends with "the import-created study was rolled
back"; into an existing study it is prefixed "study registered but" instead.

Resolution only sees public records (see `qiita_common.models.ena`), so these checks
rarely fire in practice; they enforce the rule rather than assume it.

### ENA availability re-check on re-import

A run Qiita already holds can stop being public between imports: ENA suppresses,
withdraws, or replaces it. The Portal endpoint that resolution uses only ever
returns public records, so it cannot report this itself — **re-importing the
same study**
checks it. Every held run the fresh Portal response no longer names as public is
looked up against ENA's Browser API (`summary/{accession}`), which reports every
run's status regardless of availability. Runs are asked for in batches; a batch
that returns HTTP 500 is re-asked one run at a time, so one run ENA can't serve
doesn't fail the rest. Each request is retried once on a transport error or
a 5xx.

- **Public** (or the run reappears as public in the Portal's fresh response)
  clears any existing flag.
- **Any other status ENA reports** flags the run, storing ENA's own status text on
  `sequenced_sample.ena_status`, and a `flagged_unavailable` outcome on the batch
  item naming it. The outcome is recorded as soon as the flag commits, so it stays
  on the item even if a later step fails it.
- **A run that still errors on its own — HTTP 500 (per ENA's docs, a withdrawn
  run), or a response that leaves it out (observed live for a nonexistent
  accession) — fails the whole item and writes no flags**: neither is evidence a
  run is unavailable, and an availability check never leaves a run half-updated.
- **A status this codebase does not recognize** fails the item the same way.

A run-list import re-checks only its listed runs, and none when ENA does not return
their study or returns it non-public. A listed run ENA no longer returns is not flagged;
it fails the item as unavailable (see [Importing chosen runs](#importing-chosen-runs)).
Re-import the whole study to flag it.

**A study blocked by one run.** A held run that keeps returning 500 fails every
re-import of its study before anything new registers. Check the run on the ENA
Browser by hand; if ENA has withdrawn it, retire its prep_sample
(`qiita prep-sample retire --prep-sample-idx N --reason "withdrawn from ENA"`). A
retired run is not re-checked, so the next re-import proceeds.

The same check runs when a re-import has nothing new to register: the study is
absent from the Portal, is not public, or has no public runs. The Portal drops
non-public runs, so "every run suppressed" arrives this way. If Qiita holds a
study created by an earlier import, its held runs are checked and flagged or
cleared, and the item fails naming any it flagged.

**A held run left off its pool's download.** A run flagged before its pool's download
read the roster is left off that download. If ENA later releases it again, the
flag clears, but the pool's download has already completed. The re-import tickets
such a run: a new download ticket for the pool, restricted to the runs it left behind.

**The exclusion rule: a flagged run is skipped wherever a sample-selecting query
already filters out a retired prep_sample.** That includes the download roster,
the block planners, the run, pool and study rosters, the amplicon pool roster, the
rollups and exports, `has_sequenced_sample` (so a pool whose only runs are flagged
gets no download ticket) and the backfills. It is not deleted or retired, so it stays
visible on the sample's own record and reappears the moment a later re-import finds
it public again. Two things do **not** filter it, deliberately: a route that reads
a sample by its own id (`read_masked`, alignment/assembly DoGets, the per-sample
masked-export ticket) is not gated on `retired` either and is not gated on the flag;
and pool delete plus the `ena_run_accession` re-registration dedupe must keep
seeing a flagged row to work at all.

**Nothing is cancelled automatically.** Flagging logs (does not act on) any
non-terminal work ticket still touching the run's pool or sample, naming the
ticket so an operator can cancel it through the existing
`POST /api/v1/work-ticket/cancel` filter if the work is no longer wanted.

**Limits:** detection only happens on re-import — there is no periodic recheck of
a study nobody has re-submitted. An `export_id` minted before a run was flagged
stays valid; a published identifier does not change because ENA's availability
did.

### REST surface

- `POST /api/v1/ena-import-batch` — body: `{accessions: [...]}`. Returns `202` immediately with a batch
  handle and one `pending` item per study accession, plus, when run accessions are
  given, one with a null `ena_study_accession` holding them all; the resolve/register/
  submit work for the whole batch runs in the background. **Admin-only**
  (wet_lab_admin or system_admin) — this is an operator gesture, not something an
  end user submits, mirroring bcl-convert's own admin-only submission.
- `GET /api/v1/ena-import-batch` — the newest batches first (`submitted_by=me` for your
  own, `since` an ISO-8601 timestamp with timezone, `limit` default 20, max 100), each with
  its idx, `created_at` and a count of items per state, rolled up as below.
  Admin-only.
- `GET /api/v1/ena-import-batch/{idx}` — the batch's current, rolled-up per-item
  status (the run item is split into one item per study once its runs resolve):
  `pending` / `resolving` / `registered` / `downloading` / `done` / `completed_partial` /
  `failed`, with `study_idx` and the download ticket idx(s) once resolved, and a
  `failure_reason` on any `failed` or `completed_partial` item. An item whose download
  ticket failed or was cancelled reports `failed`. An item whose ticket completed but
  has a run that failed and stored no reads reports `completed_partial`;
  its `failure_reason` lists the failed runs, and each shows in `ena_runs` as
  `download_failed` with its `failure_reason` and `failure_type`. Each run whose
  reads are stored shows its `reads_source` (`sra` or `ena`) and the
  `download_integrity_check` its reads passed or skipped; both are null for a run stored before sources
  were recorded. Also admin-only.

A control-plane restart re-drives every item still `pending`, `resolving` or
`registered`, unless the batch's submitter has since been disabled or retired: those
items fail with that reason instead, and a re-import by an active admin picks
them up. An import already running when its submitter is disabled or retired fails each
item with the same reason at the next download ticket it submits.

`qiita submit-ena-import ACCESSION [ACCESSION ...]` (or `--from-file FILE`, one accession
per line — blank lines and whole-line `#` comments are skipped, but a line may not
carry a trailing comment or more than one accession) drives the batch endpoints above.
It validates every accession locally before submitting — one bad shape refuses the
whole call — then by default polls to terminal with `--poll-interval-seconds` (default
2s) between polls up to `--timeout-seconds` (default 86400s); `--no-watch` returns
right after submit. A transient failure while polling — a dropped connection or a 5xx —
is retried until the timeout instead of failing the watch; any other HTTP error is
fatal. Exit codes: `0` every item reached `done`; `1` an item ended `failed` or
`completed_partial`, the watch timed out (naming each still-pending item and its last
known state), an HTTP error, no token was found, or the POST was sent but no response
came back or a gateway answered 502/503/504 (printing the `qiita ena-import-list --mine
--since TS` command to run); `2` bad input
(a malformed accession, a bad `--from-file` line, an out-of-range flag); `130` Ctrl-C,
naming the batch to poll if the POST had already succeeded, or otherwise the same
`ena-import-list` command. `qiita ena-import-status IDX` reads a batch's current state and
always exits `0` once the read itself succeeds. See the REST bullets above for the
state set and what each field means.

The actual read download runs as the `download-ena-study` workflow
(`workflows/download-ena-study/1.0.0.yaml`), the same `qiita ticket status` /
`qiita ticket logs` / `qiita ticket run` commands used for any other workflow apply to
it once submitted.

### Metadata harmonization

Every ENA-imported biosample is bound to the **ERC000011** checklist (the ENA default
sample checklist) — the same shared checklist model every other metadata path in
Qiita uses. `GET /api/v1/ena-import-batch/{idx}` returns an `ena_runs` array per item,
one entry per ENA run carrying its `status` (`registered` / `skipped_already_present` /
`excluded` / `failed` / `unsupported` / `flagged_unavailable` / `download_failed` —
`flagged_unavailable` comes from a re-import's ENA availability re-check, see above) and
a `failure_reason` on every status but `registered` and `skipped_already_present`.
`unsupported` marks a run whose library strategy and source have no curated protocol,
so there is nothing to retry until one is added. `download_failed` also carries
a `failure_type`. A mapped value its global field's type cannot hold (a latitude of
`39 deg`) does not fail the run: the global field stores `not provided`, the submitted
text is kept study-local as `<field> (as submitted)`, and the run's harmonization
warnings name it (unless a raw ENA attribute already carries that `(as submitted)`
name; then the run fails on the value). A latitude or longitude with its hemisphere
after it (`39N`, `12.5 W`) is not such a value; it is signed and stored as a number. A
cross-study metadata slot collision still fails the run, surfacing as that run's
`status: failed` + `failure_reason`, isolated per-run exactly like an unmappable
platform or a suppressed run (see *Non-public studies and runs* above). When every run
fails, the item's `failure_reason` groups the runs by cause, naming each cause once
with how many runs hit it. A checklist-required field ENA did not supply is not itself
an error — the checklist binding, not enforcement, is what harmonization records.

**A stored `not provided` is not rewritten by a re-import.** A biosample first
registered with the fallback (a value its global field could not hold, or a field ENA
did not supply) keeps that `not provided`: resolve-by-accession returns the existing
biosample unchanged, so a later re-import of the same accession — or a second study
linking the same biosample — sees the original value, and the submitted text stays in
the first study's `<field> (as submitted)`. To correct a value after the fact, fix it
at ENA and PATCH the biosample's metadata directly
(`PATCH /study/{study_idx}/biosample/{biosample_idx}/metadata`, or its
`…/biosample/by-unique-field/metadata` twin); re-importing the accession alone does not
update it.

**A sample with zero ENA attributes is a legitimate, common result, not an import
failure.** Real ENA/DDBJ samples sometimes carry no `<SAMPLE_ATTRIBUTE>` elements at
all (confirmed live against DDBJ study `PRJDB40364`'s sample `SAMD01818724`). Such a
sample still registers normally — study, biosample, and sequenced/prep rows are all
created — it simply harmonizes against an empty attribute map, so it carries no
globally-linked metadata.

**Both the GSC-MIxS display-name and the underscore MIxS short-name vocabularies are
recognized**, since real submitters (notably DDBJ) commonly use the latter:
`collection_date`, `geo_loc_name`, `lat_lon`, and `depth` are harmonized onto the same
global fields as their `collection date` / `geographic location (...)` / `depth`
display-name twins. `geo_loc_name`'s `country:region:locality` value contributes only
its country/sea part; `lat_lon`'s combined `"<lat> <N|S> <lon> <E|W>"` value splits
into the separate latitude/longitude fields (negated for S/W), or is left as raw local
metadata if it doesn't parse (including an INSDC missing-value marker like
`"missing"`, which real DDBJ submissions do use for `lat_lon`). The split checks
shape only: a latitude past ±90 or a longitude past ±180 (or a non-finite value),
from `lat_lon` or either coordinate tag, is a metadata parse error on every biosample
write, so the run fails to register with that error as its `failure_reason`. The three
environmental-context tags (`env_broad_scale`/`env_local_scale`/`env_medium`, and
their GSC-MIxS display-name twins) stay unmapped in either vocabulary — see
"No ENVO harmonization or free-text host matching" below.

**Taxon ids come from ENA.** A new biosample's `taxon id` is the run's `tax_id` and its
`host taxon id` is the run's `host_tax_id`. An id is written only if it is a loaded NCBI
Taxonomy term (`qiita-admin terminology prepare-taxdump` loads more, but biosamples
already imported are not revisited); anything else is written as `not provided` and
listed in the run's `metadata_warnings`. A `host_tax_id` that is loaded is written even
when it disagrees with the host the biosample's `tax_id` implies, with a warning. A
`host_tax_id` equal to the biosample's own `tax_id`, or to a taxon in the table (the
curated list of biosample taxa with an implied host, or none) or to the bare `metagenome`
taxon, is not a host and is ignored, with a warning.

With no usable `host_tax_id`, a free-text `host` that is not a missing-value spelling such as
`missing` or `unknown` gives `not provided` and a warning quoting the text. Otherwise the host comes
from the table: the listed human and mouse metagenomes give that host, and the listed
hostless environments such as seawater or soil leave `host taxon id` out, meaning the
sequenced sample is submitted with no host depletion. A taxon the table does not cover
gives `not provided`, and host-filter resolution then returns unresolved and submit
refuses. `qiita-admin backfill host-taxon-id` reads the same table; it is run once, in the
deploy that made an absent value mean no host (bucket 2, before the restart), and never
after, because from the restart an absent value is deliberate. An attribute tag
named `taxon id` or `host taxon id` is dropped with a warning, since those fields are
filled from the run's taxon ids (falling back to the table, or to `not provided`).

A warning appears only on the run that created the biosample, so after a re-import or for
a later run on the same sample, check the creating batch.

A stored `not provided` stops host filtering at submit (unless the biosample's
`qiita sample type` makes it a control), and nothing rewrites it:
`qiita-admin backfill host-taxon-id` skips a biosample that already has a `host taxon id`
row, and a re-import does not revisit it (#669). To correct one, write the field on that
biosample with `PATCH /study/{S}/biosample/{B}/metadata` and body
`{"host taxon id": "<NCBI taxon id>"}`, or from the CLI:

```
qiita biosample patch-metadata-by-unique-field --study-idx S \
  --unique-field-display-name "ena sample id" --unique-field-value <sample alias> \
  --metadata "host taxon id=<NCBI taxon id>"
```

The value is a loaded NCBI Taxonomy id, `not provided`, or `not applicable`. Either path takes
one biosample per call and needs `member` or above on the study, or `wet_lab_admin`; a field or
value above your tier on the study is refused with 403.

Write `not applicable` only to correct a `not provided` biosample that turns out to have no host:
biosample metadata has no delete route, so the field cannot go back to absent, and host filtering
reads `not applicable` as no host.

ENA's `neg_cont_type` and `pos_cont_type` tags (also spelled `negative control type` and
`positive control type`) are kept as study-local text and never make a biosample a control,
because submitters commonly record the study's control on every BioSample, host-associated
ones included. To mark a real control, set its `qiita sample type` to a control term (the
`negative` and `positive` sections of `qiita_common/data/control_types.yml`, such as
`control_blank`) with the same PATCH route and body `{"qiita sample type": "control_blank"}`,
or with `qiita biosample patch-metadata-by-unique-field` and
`--metadata "qiita sample type=control_blank"`.

## Scope and limits

These are **hard limits** of the current import surface, not partial-implementation
gaps expected to close soon (except where noted):

- **Reads and metadata only.** No host-genome handling, no downstream processing
  beyond landing raw reads in DuckLake — an imported study's reads still go through
  the normal read-mask / alignment pipeline like any other ingested data.
- **INSDC archives only.** ENA, SRA and DDBJ mirror each other and every accession
  resolves through ENA's API, so the archive that minted it does not change the path.
  The mirrors are not complete, though: reads come from NCBI's SRA first and ENA second
  (see "Where the reads come from" below), whichever archive minted the run.
  GSA (China National GeneBank / BGI) and CNGB are out of scope; there is no resolver
  or accession-prefix support for either.
- **No Aspera.** The download job fetches over `http`: no Aspera key-staging
  exists in this compute environment. The transport is the job's to choose, so
  neither the batch nor its tickets pin one.
- **DDBJ / legacy-platform metadata is a known gap, not yet closed.** The platform
  and library-strategy mapping tables cover the INSDC/ENA-native platform and
  strategy vocabulary; a DDBJ-submitted record with a legacy or DDBJ-specific
  platform string can fail platform mapping for that run alone (isolated, per the
  per-run failure model above) rather than importing correctly. Filling out DDBJ
  coverage is deferred to the backlog.
- **A non-amplicon run deposited with `library_selection` PCR is refused.** PCR selection
  marks an amplicon library, so a run whose `library_strategy` is not `AMPLICON` but whose
  strategy and source would otherwise map to metagenomics or transcriptomics (including
  `RNA-Seq`/transcriptomic) contradicts it. That run fails alone with a
  `failure_reason` naming the selection; its siblings import. Deposited metadata is not
  rewritten and the import has no override. Once the depositor corrects the ENA record,
  a re-import picks the run up. An operator who knows the run is amplicon can instead
  register it by hand: a biosample carrying the run's `ena_sample_accession` (the import
  rolled its own back; a later re-import reuses one with that accession), then
  `POST .../sequenced-sample` with `short_read_amplicon` or `long_read_amplicon` as its
  `prep_protocol_idx` and the run's `ena_run_accession`, in a new `sequenced_pool` with its
  own `download-ena-study` ticket, as under "Re-importing" above. #383 tracks inferring the
  protocol from the reads instead. `RANDOM PCR` and `RT-PCR` are different selections and
  are not refused.
- **No ENVO harmonization or free-text host matching.** Free-text environment and host
  fields ENA supplies are kept as study-local text as given; only ENA's numeric
  `tax_id` and `host_tax_id` are cross-referenced to NCBI Taxonomy. Also deferred to the
  backlog.

## The duckdb-miint dependency

Metadata resolution and read download both go through `duckdb-miint` table functions,
not a hand-rolled ENA client:

- `read_ena` — study header + run list.
- `read_ena_attributes` — per-sample attributes, one map per sample. A tag with one value is
  stored as is. A tag ENA repeats with several values is stored study-local as a JSON array of
  its sorted distinct values (`["10", "5"]`), never on a typed global field.
- `read_ncbi_sra_sequences` and `read_ena_sequences` — the actual read download, called by the
  `ingest_ena_reads` compute job once a pool's runs are registered.

**Where the reads come from.** Each run's reads are fetched from the first source that
has them, in the ticket's `download_source` order: `sra,ena` by default, `sra`, `ena` or
`ena,sra` in a manually submitted ticket's `action_context`. From SRA, miint's
`read_ncbi_sra_sequences` reads the run by accession from NCBI's AWS Open Data bucket
(`https://sra-pub-run-odp.s3.amazonaws.com`), with no lookup call; from ENA, `read_ena_sequences` reads its
FASTQs from `ftp.sra.ebi.ac.uk`. SRA comes first because ENA's file server is slow from
the compute nodes and lacks some NCBI-submitted runs (in PRJNA1222153, SRR32306058 and
SRR32306112 have no reads at ENA). Metadata still comes from the ENA Portal either way.
A run comes from ENA instead when SRA has no object for it, miint refuses it (cSRA,
SRA Lite, PacBio or Nanopore consensus databases, unknown encodings), the object is
damaged, it holds no reads (no pairs, for a paired run), its counts disagree with the Portal's (below), or a dropped
connection or 5xx outlasts DuckDB's retries. A run that the Portal has no record of, or
for which it answers with rows that disagree (on counts, layout, FASTQ count or how many of the files miint reads have no `fastq_md5` digest) or with a
layout other than `PAIRED` or `SINGLE`, is read from neither source: SRA's copy is checked against the Portal and ENA's files are found
through it. The Portal's record of each run is read once per download attempt, in one read for all the ticket's runs still to fetch
(`execute` in the job says why). A failure to read it is not a fallback: ENA's FASTQs
are found through the same Portal, so every run still to fetch in that attempt fails as
an ENA failure would. A run no source can supply fails with a reason giving each
source's answer; it counts as retriable if either failure was. With
`MIINT_ENA_PORTAL_URL_BASE` set in the job's environment (ENA's Portal pointed at a
local stand-in), SRA is skipped, and a ticket naming only `sra` fails before any
download. Nothing forwards that variable into a SLURM job, so setting
it in `compute-orchestrator.env` does not skip SRA on the cluster; it takes effect where
the job inherits the setter's environment (the local backend, the e2e harness). Each
stored run's source is recorded on its sequenced_sample (`reads_source`) and shown in
the batch status and, as a count per source, on the download ticket's digest row
(`stored runs: 3 from SRA, 1 from ENA`).

**Integrity.** A run read from SRA must match the Portal's `read_count` and `base_count`
(`portal_counts`), on top of the checksums miint's SRA reader verifies; a run the Portal reports
no reads for has only those checksums (`sra_checksums`), and one it reports a
`read_count` but no `base_count` for (0 or none) is compared by its read count alone; a
run read from ENA is checked against `fastq_md5` (below), and also against the Portal's
counts when it reports them, except the copy that `_is_uncompared_ena_copy` in
`jobs/ingest_ena_reads.py` names; `_unchecked_uncompared_copy` says when that copy is
refused. The check applied is recorded beside the
source (`download_integrity_check`), or `fastq_md5_skipped` when miint read one of the
run's FASTQs without checking its md5. What each
check covers and misses is on `IntegrityCheck`; the read count ENA reports for some
paired runs is on `_portal_read_counts`.

**A retry keeps the source a run's reads were numbered from.** A run's read numbering is
minted from the count its source returned, before the durable copy is written. If that
attempt dies after the mint, a retry of the same ticket asks only that source, since the
other source's copy can hold a different number of reads (nothing refuses either copy
when the Portal reports no counts to check them against); while that source is down the
run waits, and the ticket retries. If that source refuses the run for good (its object
gone, say), the run fails, its reason saying only that source was asked; getting it from
the other source means removing the pool (`qiita delete-sequenced-pool --force`, which
takes every prep_sample in the pool with it) and importing again. An attempt that may not
reuse the run's numbering (another ticket's, or one of a ticket that is no longer
running) is refused before it downloads anything and leaves the run's
`read_source.json` alone, so re-driving the ticket that numbered the run, where the
refusal advises a re-drive, still asks that ticket's source. A ticket that numbered a run under the code before sources were
recorded, which read ENA only, and so left no record, is kept on ENA the same way.

**A run is stored all paired or all single-end.** ENA lists three FASTQs for a paired run
with unpaired spots: `<run>_1.fastq.gz` and `<run>_2.fastq.gz` with the pairs, and
`<run>.fastq.gz` with the spots that have one read. From SRA, miint returns every spot, an
unpaired one with `sequence2` NULL; which files `read_ena_sequences` reads is in miint's
[docs](https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences). A run the Portal calls `PAIRED` stores only
its pairs, and so does a `SINGLE` run whose pairs outnumber its unpaired spots. Every other
`SINGLE` run stores all its spots single-end, dropping the mates of its pairs (why:
`_stores_pairs_only` in `jobs/ingest_ena_reads.py`). Stored pairs are numbered from 1 in
spot order. A `PAIRED` run whose copy has no pairs falls back to the next source; with no
pairs at any source it is refused ("zero read pairs"). SRA's copy is compared with the
Portal's `read_count` and `base_count` on every spot before anything is dropped. ENA's
copy is compared too, except as **Integrity** above says.

| Run | Portal `read_count` | Pairs in SRA's copy (2026-12-13) | Pairs in ENA's `_1`/`_2` (2026-12-01) |
|---|---|---|---|
| DRR274142 | 42,008 | 41,775 | 41,775 |
| SRR18979563 | 7,770 | 7,767 | 7,767 |
| SRR14651869 | 47,970 | 14,521 | 14,521 |

`test_sra_and_ena_store_the_same_reads_live` compares the rows each source stores.

A run stored by an earlier build can hold both kinds of row (all 42,008 rows of
DRR274142, say), and a sharded alignment refuses its prep_sample. `[admin]` In
`make lake-shell`, these prep_samples are the ones that hold both kinds of row (the query
reads every row of `read`):

```sql
SELECT prep_sample_idx, count(*) AS reads, count(sequence2) AS pairs
FROM qiita_lake.read
GROUP BY prep_sample_idx
HAVING 0 < count(sequence2) AND count(sequence2) < count(*)
ORDER BY prep_sample_idx;
```

`[operator]` Importing one again means removing its pool first
(`qiita delete-sequenced-pool --force`, system_admin only, which takes every prep_sample in
the pool with it).

The row-for-row match holds for runs NCBI or DDBJ took in (SRR, DRR). For a run ENA took
in (ERR), NCBI's object is its own rendering of ENA's, and can number or pair the spots
differently. Both copies pass the Portal check, so which rows are stored depends on the
source. Probed 2026-12-01: ERR10107050 holds the same 2,618 spots either way, but under
different spot numbers (2,617 rows differ by `sequence_index`); in ERR10360961, NCBI's
object holds all 12,924 reads as unpaired spots, while ENA's FASTQs pair 3,652 of them.
SRA's copy of such a run then has no pairs, so it is stored from ENA's 3,652.

`download_integrity_check` records the strongest check a run's source has, not every
check that ran: `fastq_md5` for a run from ENA whether or not the Portal reported counts
to compare. A run from ENA with any FASTQ that miint read without checking its md5 (below) is
`fastq_md5_skipped` instead, unless it is the copy that `_is_uncompared_ena_copy` names,
which is refused; the job learns of the skip from the warning that miint writes to
`miint_warnings()`. The cases where a run reads `fastq_md5` though a file went unchecked
are listed on `IntegrityCheck` (`qiita_common/models/ena_import.py`).

**md5 verification.** `read_ena_sequences` verifies each FASTQ it downloads against
ENA's published `fastq_md5` by default (`verify_md5`, duckdb-miint#172; see miint's
[`insdc_ena` docs](https://the-miint.github.io/duckdb-miint/insdc_ena/)). A
mismatch fails the step. miint cannot tell a transfer truncated on a gzip member
boundary from bytes that really disagree with the digest, so the step is retried up to
the ticket's retry limit. When the retries run out and no run was stored, the ticket ends
FAILED with failure_type `permanent` and both digests in the reason. If another run of
the pool was stored, the mismatched run is recorded `retriable` and the item reads
`completed_partial`. A run that broke mid-download
(including a corrupt body that surfaces mid-stream) and an HTTP 5xx, 408 or 429 from ENA
or its file server, a failed connection to the server and an HTTP status 0 (no usable
status) are retried the same way, as are ENA's "Not all results may have been
written" answer and a gzip that ends before its end marker. A run whose file returns a
404, or a page or an empty body instead of gzip, fails at once.

Where verification does not apply (miint lists the cases under `verify_md5`) the run
still registers, recorded `fastq_md5_skipped`, except as **Integrity** above says. A run that comes back empty fails
permanently.

**Dropped connections are retried by DuckDB.** A FASTQ download retries a dropped HTTP
request up to 8 times, at random waits that add up to about 35 s on average and 70 s at
most. An open whose
requests all drop goes through those retries twice (duckdb-miint#391), up to about 140
s. This covers FASTQ downloads only: [`docs/duckdb-miint.md`](../duckdb-miint.md) says
what miint's Portal requests do. A 3 GB run makes about 95 requests, and DuckDB also
limits how many retries they make together, to about 50 dropped connections a run. A run
that reaches the limit fails with `retry quota for '…' exhausted` in its reason and is
retried up to the ticket's retry limit, like a run that broke mid-download. The retry
values are constants (`MIINT_HTTP_RETRY_SETTINGS` in `qiita_compute_orchestrator.miint`,
whose comment says how DuckDB spends and refills the limit), not configuration: changing
them takes a code change and a release, and the limit itself has no setting.

A pool with a sequenced_sample whose `ena_run_accession` is not exactly one run accession
(an experiment, sample, study or malformed accession, or one with surrounding whitespace)
fails before any download. Only a row stored before create and PATCH began refusing such
values (`422`) can reach this. The ticket is FAILED `permanent` at once and emailed with a
reason naming each such prep_sample; past a fixed length the list ends with `…`. To
correct them, find the sequencing run in the ticket's `scope_target`, map each prep_sample
to the `sequenced_sample_idx` the PATCH takes (the list gives both beside each
`ena_run_accession`), patch each, then redrive the ticket, which reads the roster again:

```
qiita ticket status <work_ticket_idx>
qiita sequenced-sample list --sequencing-run-idx <sequencing_run_idx>
qiita sequenced-sample patch --sequenced-sample-idx <sequenced_sample_idx> --ena-run-accession <run>
qiita ticket run <work_ticket_idx>
```

A run that fails in a way a retry cannot clear (a format error, a run with no sequence
data, a 404, zero reads) does not fail its pool when another run
was stored: the other runs load, the ticket completes, and the failed run is recorded with
its reason and `permanent` failure type (the item reads `completed_partial`). A run
whose failure a retry could clear, but which failed on every attempt, is recorded the same
way after the ticket's last attempt, as `retriable`, and a re-import retries it. The ticket
is COMPLETED, so the submitter gets the work-ticket digest unless they opted out of
processing emails; the digest row reads `partial: N runs failed` with a pointer to the
batch status, which lists the failed runs, and the ticket carries no `failure_reason`. If
a run failed in a way a retry could clear, the step fails and retries until the last
attempt, and a run that failed permanently is fetched again on each retry, so a large one
is downloaded again. Any other error fails the step as a whole: out of memory retries with more memory,
a segfault retries on the same resources, and anything else (a local disk fault) leaves the
ticket FAILED and redrivable.

When no run was stored and the retries run out, or at once when none of the failures is one
a retry could clear (a 404), the ticket is FAILED `permanent` and
emailed with its reason.
Read the reason first. A dropped transfer or an ENA outage: redrive the ticket
(`POST /work-ticket/{idx}/run`) once ENA is healthy; a redrive resets `retry_count`, so it buys
the full budget again. A bad digest or a 404:
compare against the ENA Portal before redriving, since the same bytes fail the same way;
if the run is gone or its digest is wrong at ENA, re-import once ENA is corrected. A gzip that
ended early: check whether the run's ENA URL redirects or returns an empty or non-gzip body
(miint reports that as a truncated gzip too); a cut transfer clears on a redrive. Each
retry resubmits the whole `ingest_ena_reads` step (resources: `baseline_resources` in
`workflows/download-ena-study/1.0.0.yaml`), the requeue follows the failure with no
delay or backoff, and `max_retries` is the ticket's one budget, shared with the OOM and
timeout retries of that step and with the retry of a step killed by a segfault (SLURM
exit 139; the crash's stack is in `qiita ticket logs --attempt <crashed attempt>`).

**Network access.** The control-plane host resolves metadata from `www.ebi.ac.uk`, and
the SLURM compute nodes running `ingest_ena_reads` reach `www.ebi.ac.uk`,
`ftp.sra.ebi.ac.uk` and `sra-pub-run-odp.s3.amazonaws.com`, all over HTTPS. Deploy rows
HEAD those hosts so a blocked one fails at deploy rather than at the first import —
`ena-reachability` from the control-plane host, `probe/ena-from-compute` and
`probe/sra-from-compute` from a compute node. What each row covers, what a green one
does *not* prove, and which hatch skips which are in
[`redeploy.md` §7](redeploy.md#7-verify).

An accession is checked against miint's
[`insdc_accession_kind`](https://the-miint.github.io/duckdb-miint/insdc_ena/#insdc-accession-kind)
forms.

Submit takes study and run accessions; anything else, including a well-formed sample or
experiment, is refused at submit (CLI exit 2, HTTP 422) and no batch is created. An accession
of the right shape that ENA does not recognize fails loud with an actionable message
rather than resolving to a silent empty result.
