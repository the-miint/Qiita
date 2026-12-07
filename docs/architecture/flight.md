# Arrow Flight Surface

## Client Interfaces (Unresolved)

Client interfaces are the user-facing layer through which researchers and systems interact with Qiita. All interfaces authenticate via AuthRocket (OAuth2/JWT) and connect through the nginx gateway.

**Candidate interfaces** (to be discussed):
- **CLI** — command-line tool for scripted/automated workflows. Would speak both REST (control plane) and Arrow Flight (data plane) for data upload/download.
- **Web application** — browser-based UI for study management, search, and monitoring. REST-only (control plane). Bulk data transfer would be delegated to CLI or SDK.
- **Python/R SDK** — programmatic library for use in analysis scripts and pipelines. Would wrap both REST and Arrow Flight APIs, providing native DataFrame integration (pandas, polars, R data.frame).
- **Notebook integration** — Jupyter/RStudio integration, likely built on top of the SDK.

## Arrow Flight Operations (no custom .proto needed)

- **DoGet**: select by key (table + integer identifiers encoded in signed Flight ticket)
- **DoPut**: upload data (stream RecordBatches to shared filesystem via FlightDescriptor, authorized by signed action token)
- **DoAction**: register file (`ducklake_add_data_files`), delete by key, insert-from-processing-method (authorized by signed action token)
- **`count_doget`** (DoAction, authorized by a DoGet ticket): how many rows a DoGet of the same ticket streams. Every DoGet consumer, in jobs, the control plane and the CLIs, opens its stream through `qiita_common.flight_stream` and fails when the stream delivered a different number, which catches a stream that ends short without an error.

### Concurrency bound

Every DoGet and every DoAction borrows one connection from a bounded pool
([`qiita-data-plane/src/pool.rs`](../../qiita-data-plane/src/pool.rs)), so the
pool's size is the number of DoGets and DoActions one data plane serves at once.
**DoPut is bounded separately**, by
`FLIGHT_MAX_CONCURRENT_DOPUT` permits rather than by the pool: an upload streams
straight to Parquet without touching the catalog, so it borrows no connection,
and its cost is the batches in flight, which grows with both the number of
uploads and their batch size. **It bounds uploads, not bytes**, and nothing
derives it from the host, so a small host needs the value lowered by hand; the
measurements, and what the default costs at the batch size the CLIs send, are on
`DEFAULT_MAX_CONCURRENT_DOPUT` in `qiita-data-plane/src/config.rs`. A request that arrives with every
connection (or permit) taken is refused immediately with gRPC
`RESOURCE_EXHAUSTED` and a message naming the bound, rather than queued — the
reasoning, and the edge limits it rests on, are in `pool.rs`. **No client retries
the call itself.** What a refusal becomes instead depends on the caller: a
native job step is classified `data_plane_transient` and re-dispatched by the
runner, a control-plane pre-loop fetch is held for an operator redrive, a
DoAction from the control plane's action library is classified the same way and
re-run by the runner when a workflow `action:` entry made it, or answered with a
502 when a REST route did, and a refused
upload reaches a person — both DoPut clients are the user-facing CLIs
(`qiita reference load`, `qiita submit-reads`), which classify nothing and print
the message. When the runner re-runs a step or an `action:` entry the data plane
refused as busy, it waits between attempts without spending the ticket's retries
(`_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS` in
[`runner/_workflow.py`](../../qiita-control-plane/src/qiita_control_plane/runner/_workflow.py)). The
same classification covers the data plane's other recoverable failures — it
could not open a connection, a catalog write lost a serialization race, a signing
token aged out — from one shared module
([`qiita_common.data_plane_errors`](../../qiita-common/src/qiita_common/data_plane_errors.py)).

Each pooled connection carries its own `threads`, `memory_limit`, `temp_directory`
and `max_temp_directory_size`, overridable per deploy (`DUCKLAKE_POOL_SIZE` and
the `DUCKDB_*` vars in `.env.data-plane.example`). Unset, `memory_limit` is divided
at boot from the memory ceiling the process detects for itself, and `threads` from
the CPU budget it detects, divided by the local instances and the pool size
(`derived_threads` in `qiita-data-plane/src/config.rs`). The spill cap is the explicit
`DUCKDB_MAX_TEMP_DIRECTORY_SIZE` when set; else, when `DUCKDB_TEMP_DIRECTORY` is set,
it is derived from that filesystem's free space; else it is a 4GiB default
(`spill_cap` in `qiita-data-plane/src/config.rs`). A read runs with insertion
order off, so a DoGet's rows arrive in no defined order; a client that needs one
orders them itself. A DoAction that writes to the lake runs instead on one
thread with order on, so what it writes keeps its source's order (`LakeWriter`
in `qiita-data-plane/src/pool.rs` says why one thread). The size is a catalog budget
too: each attached connection holds one lake-Postgres backend for as long as it
lives, each of up to `LOCK_SESSIONS` lake lock sessions (`qiita-data-plane/src/lake_locks.rs`)
holds one more while it is open, and every data-plane process on every host draws on
the same `max_connections`.

### DoGet stream compression

A DoGet client may ask for a zstd-compressed Arrow IPC body by sending the
`qiita-ipc-compression: zstd` gRPC metadata header. **The default is
uncompressed**, and an unrecognized value is rejected rather than ignored —
a client that asked for compression and silently did not get it would draw the
wrong conclusion about its own transfer. `zstd` is the only codec offered; LZ4
measured at roughly half its ratio on every production shape.

**Off by default is deliberate, and the reason is not obvious: compression makes
a DoGet *slower* over a fast link.** Break-even is
`bandwidth = encode_rate × (1 − 1/ratio)`, which measurement puts at ~4 Gbit/s —
a 775 MiB alignment stream takes 0.65 s uncompressed over 10 GbE against 1.53 s
with zstd, but 6.5 s against 2.9 s over 1 GbE. Every in-repo caller sits above
that line (the control-plane runner reaches the data plane over loopback,
compute jobs over the cluster fabric), so none of them sends the header. It is
for clients on slow links, and `qiita-admin masked-read-export` exposes it as
`--compress` because that is the DoGet whose payload is largest. It is not the
only off-site DoGet — `qiita reference genome-export` (`cli/user/reference.py`)
is a user-facing client and streams too; it does not opt in yet, and the flag is
the pattern to copy when it should.

The server cannot choose this itself: the deciding input is the *client's*
bandwidth, and behind nginx the data plane cannot even see the client's address.

**gRPC's own `grpc-accept-encoding` negotiation is not an alternative, and the
reason is the client, not the protocol.** tonic can compress a whole gRPC
message (`CompressionEncoding::Zstd`, behind its `zstd` feature), which would
cover `data_body` — so on its face it is a candidate. What rules it out is that
our client cannot ask for it: capturing the HTTP/2 HEADERS frame a pyarrow Flight
client sends on a DoGet gives `grpc-accept-encoding: identity, deflate, gzip`
from `grpc-c++/1.71.0 grpc-c/46.0.0`, with no zstd, so a server offering zstd at
the transport layer would negotiate down to nothing every time. (Separately, the
IPC codec is stamped per record-batch message by the writer, which is why the
custom header lives at that layer rather than the transport's.)

Header name constants: `IPC_COMPRESSION_HEADER` in
`qiita-data-plane/src/flight_service/doget.rs` and its twin in
`qiita-common/src/qiita_common/flight_constants.py`.

### DoGet column projection

A Flight ticket carries an optional `columns` list beside its row scope. The
control plane validates it against a per-table allowlist at mint time and signs
it; the data plane validates it again and projects exactly that set, in that
order. Validating twice is deliberate — the control plane's copy turns a typo
into a 422 with a useful message, and the data plane's is the defense-in-depth
that keeps a signed name out of interpolated SQL, the same argument
`ALLOWED_FILTER_COLUMNS` makes for the filter.

**Two tables are projectable, and only `alignment_visible` *requires* a column
list.** The rule per table is `PROJECTION_RULES` in
`qiita-data-plane/src/flight_service/query.rs`, mirrored at the signer. Every
other DoGet table streams `SELECT *` and rejects a list rather than ignoring one.

`read_masked` takes an optional list. A ticket without a list streams the
macro's full shape, which its existing readers bind; no cost of that shape has
been measured, so the data plane does not refuse it. With a list, each row is
narrowed to the named columns, and the projection reaches the `read` scan inside
the macro, so the scan skips the sequences and qualities too
(`a_read_masked_projection_reaches_the_read_scan`).

The alignment surface requires a list because of one measured number: on a
**HiFi** alignment payload of 716,187 rows (mean CIGAR ≈ 1,092 bytes), the Arrow
stream was 775.6 MiB, of which `cigar` alone was 746.1 MiB (96.2%) and the six
identifier/position columns that the feature-table consumer binds were 29.5 MiB
combined. Serving that unprojected is ~26x the bytes. Two caveats the figure needs: the projection is 6 of 23 columns rather
than "everything but `cigar`", so it is not a `cigar`-only saving; and the
equivalent **short-read** shape was never measured — short-read CIGARs are
near-degenerate, so expect a much smaller share there and do not quote 96% for
it. Meanwhile the reference tables are broadly readable by design (mirroring the
anonymous REST `GET /reference/{idx}`) and narrowing them would buy nothing
measurable.

**Changing a consumer's column set is a rollout-order decision.** The data plane
must be restarted before, or with, the control plane that starts signing the new
list — `deploy/activate.sh` restarts the CP first, so the default order leaves a
brief window where a new list reaches a data plane that predates it. A data plane
of this vintage or later refuses a ticket carrying a field it does not know
(`deny_unknown_fields` on `TicketPayload`), which makes the mismatch loud; an
older one silently applied its own idea of the projection instead.

For `alignment_visible` there is **no server-side default projection** — a ticket
without a column list is refused. Why is stated at the guard in `select_list_for`
(`qiita-data-plane/src/flight_service/query.rs`).

A consumer of either table owns its list as one constant and uses it twice — for
the ticket and for the `SELECT` that it binds — so the two cannot drift.

Allowlist constants: `PROJECTION_RULES` and its column lists
(`ALIGNMENT_PROJECTION_COLUMNS`, `READ_MASKED_PROJECTION_COLUMNS`) in
`qiita-data-plane/src/flight_service/query.rs`, and `_PROJECTION_COLUMNS` with
`_PROJECTION_REQUIRED` in `qiita-control-plane/src/qiita_control_plane/auth/tickets.py`.
Both are hand-copies (neither language can import the other) pinned by parity
tests, and each Rust column list is also checked against the live shape that it
projects: the `alignment_visible` schema, and a `DESCRIBE` of a `read_masked` call.

### Two mint paths for the alignment DoGet

`alignment_visible` is the one Flight surface with two ticket-minting routes, and
they differ in **where the cohort comes from**, which is what forces two
authorization models:

| Route | Caller | Cohort source | Authorization |
|---|---|---|---|
| `POST /alignment/ticket/doget` | service account, `ticket:doget` | the work ticket's `action_context` | scope, then a re-check of what the runner resolver validated at submit: 409 if the alignment was deprecated or a prep_sample is no longer `completed` (for the de novo arm: only the prep_samples whose assembly completed, plus a 409 if the assembly run was deprecated or a prep_sample's assembly gate left `completed` / `no_data`) |
| `POST /alignment/{alignment_idx}/ticket/doget` | human, `alignment:doget` | the request body | `Tier.VIEWER` on every study each `prep_sample_idx` links to, all-or-nothing, plus a completeness re-check; then 409 for any prep_sample that does not resolve to this alignment in its group (`definition_resolver`) |

The second exists because a scientist pulling their own data has no runner
upstream to have validated anything. It is also the only place that validation
can happen: **the signed cohort is the authorization boundary.** The data plane
verifies the signature and serves exactly the identifiers the ticket names — it
holds no notion of studies, users, or tiers, by the same design that makes it
Intentionally "dumb" in the component map above. There is no second line of
defense behind the mint, so a control-plane bug that signs an unauthorized
`prep_sample_idx` is a data leak, not a caught error.

Two consequences worth stating, because both look like over-engineering until
you know why:

- **The human mint refuses a partially-readable cohort rather than narrowing
  it.** Coverage filtering makes a feature table cohort-dependent, so a quietly
  trimmed cohort answers a different scientific question under the name of the
  one that was asked — and the bundle manifest would record a cohort the caller
  never requested. The paired *discovery* reads
  (`GET /sequencing-run/{run}/sequenced-pool/{pool}/alignment[/{idx}/cohort]`) do
  narrow, because a listing carries no scientific result; between them, you
  discover exactly the cohort you are then allowed to mint.
- **Access is checked before completeness.** Reversed, the 422 naming the
  incomplete samples would tell a caller which samples are finished for an
  alignment they have no right to read at all.

### One map and three mints that are REST, not Flight tickets

Turning those alignment rows into a publishable feature table needs four
control-plane calls, and every one is REST rather than a signed Flight ticket —
the one place bulk-shaped analytic data does not come off the data plane:

| Call | Answers | Why not Flight |
|---|---|---|
| `GET /reference/{reference_idx}/genome-map` | `feature_idx` → `(genome_idx, source, source_id)` | `genome_idx` and the genome's provenance exist **only in Postgres**; no DuckLake table carries them, and `genome_idx` is not a filter column |
| `POST /exported-identifier` | `(alignment_idx, prep_sample_idx)` → `export_id` | the identifier is *minted* here; it exists in Postgres only, and creating one is a write |
| `POST /exported-feature` | `genome_idx` \| `feature_idx` → `export_feature_id` | same — a mint, and a write |
| `POST /exported-processing` | `alignment_idx` → `export_processing_id` | same |
| `POST /exported-identifier/mask`, `POST /exported-processing/mask` | `(mask_idx, prep_sample_idx)` → `export_id`; `mask_idx` → `export_processing_id` (system_admin + `admin:masked_read_export`, for the masked-read export) | same |

That is the whole criterion: **a signed ticket can only name identifiers the
data plane can resolve**, and no call's columns exist out there. It is not a
policy exception and it does not generalize — anything whose columns do live in
the lake still goes through a ticket.

**The three mints are one namespace, not three conventions.** Each is a table
whose public handle is a GENERATED, UNIQUE column, so the guarantee that two
things never publish under one name is a database fact rather than a client
assertion; each is idempotent, so a rebuild renames nobody; and each retires
rather than deletes, because a published handle is a promise. `exported_feature`
is the hybrid — an accession wins wherever the entity has one no live row has
already published, and a minted `QF<n>` covers the rest — which is why a bundle
names its rows `GCF_000006605` rather than replacing a handle people know. The
shape, the rejected alternatives, and what a new *kind* must update are in the
three migrations (`20260810000000_exported_identifier.sql`,
`20260813000000_exported_feature.sql`, `20260813000001_exported_processing.sql`);
the FORWARD PLAN comment in each is the copy to read before adding one.
`20261113000001_exported_processing_mask.sql` adds the mask kind to
`exported_identifier` and `exported_processing` that way.
`20261116000002_exported_identifier_prep_sample_delete.sql` lets a prep_sample
delete (a sequenced-pool delete) retire the `QM<n>` handles naming it, keeping the
biosample's accession and public handle on the row.
`20261121000000_exported_identifier_processing.sql` adds the processing kind
(amplicon) to `exported_identifier`, a handle keyed on the processing run that
produced the sample; unlike the mask kind it adds no `exported_processing` arm.

**The exported identifier is the boundary where our identifiers stop.** A
published table names its samples `QM<n>`, never `prep_sample_idx` — see the
opaque-identifier rule in `CLAUDE.md`. No accession can do that job: a biosample
sequenced repeatedly has several prep_samples, so its accession cannot say which
sequencing a row came from, and an ENA run accession is NULL until submission,
which may not have happened. `export_id` names a *processed* sample — the sample
plus the processing it went through — because a feature table's rows are
processing-specific, so the same sample under two alignments is two things. The
map is the only artifact carrying both `export_id` and `prep_sample_idx`; that
pairing is its entire purpose, and it is what must not be shipped onward.

**The genome map ships in two forms**. The JSON form **refuses with a 413** above its
cap instead of truncating: a lookup table silently missing rows drops those features
from the caller's roll-up, producing a *wrong* feature table rather than a partial
one, and nobody checks a `truncated` flag on a map. The uncapped form has no cap and
needs none: the reference map is a Parquet body (`GET /reference/{idx}/genome-map/parquet`),
whose footer at the tail makes a body cut short fail to parse instead of reading back
as a shorter map, and an assembly run's is a Flight stream
(`POST .../genome-map/doget`), whose row count the reader checks against the data
plane's. A
GG2-scale reference is millions of rows, and `routes/_helpers.GENOME_MAP_HARD_CAP`
records which of the deploy's references already exceed it — which is what the
second form exists for.

**It is Parquet and not an Arrow IPC stream.** IPC is what Flight already carries
and what the client already stages through
`qiita_common.duckdb_relation.registered`, so it is where a reader would start. An
IPC stream cut at a record-batch boundary reads back short *and silent* — one
batch of three comes back as a third of the rows with nothing raised. A cut
landing mid-message does raise, so the silent case needs the cut to fall on a
boundary; that is a narrower hazard than "any truncation", and it is still one no
caller can detect. Parquet raises on both. A contract test pins each.

**Per-request memory is now unbounded, and nothing bounds concurrent requests
either.** `GENOME_MAP_HARD_CAP` incidentally capped what one JSON request could
cost; the Parquet form removes that and replaces it with nothing, so the cost
grows with the reference. Measured through the shipped path, peak RSS above
baseline is ~100 MB at 392,122 pairs and ~379 MB at 10M, for bodies of 3.5 MB and
81 MB. Roughly 60 MB of the first is the row-group buffer, which
`_export_query_to_parquet` carries as an explicit trade against wire bytes.

For scale against the route that has always been there: the JSON route materializes
`GENOME_MAP_HARD_CAP + 1` rows before it can refuse, measured at ~290 MB above
baseline — and then 413s, so it spends that to return nothing. **That cost is
fixed by the cap and the Parquet route's is not**: at 392,122 pairs the Parquet
route is the cheaper of the two, and by 10M it costs more than the JSON route ever
will. Where the two cross lies between those points and has not been measured. What
the Parquet route buys at 10M is an answer at all, where the JSON route at that size
returns a 413. Neither route bounds how many concurrent readers there are.

The body is built whole and the DB connection released before it is sent, rather
than streamed from a live cursor: a streamed body would hold a pool connection for
the length of the client's download, and `httpx` has no total-request timeout to
bound that. The ceiling that binds first is the gateway's 60 s `proxy_read_timeout`
on time-to-first-byte (`cli/_common.GATEWAY_READ_TIMEOUT_SECONDS` records the
measurement); extrapolating the measured build time, a reference somewhere past
10-20M pairs would reach it. Raising it would be an nginx change —
`deploy/nginx/qiita.conf` sets no `proxy_read_timeout` on the REST location, where
the gRPC location raises its own `grpc_read_timeout` to 3600s for the same reason.

### When a control-plane read may ship a columnar body

Three classes of read. The third exists so that "add a
Parquet route" does not become the cheapest way to ship any bulk read, including
ones whose columns *do* live in the lake and belong behind a signed ticket.

| class | answer | mechanism | today |
|---|---|---|---|
| **Listing** — browsable, truncation is a valid answer | JSON + `truncated` | `cap_rows` | processing, mask, biosample, prep_sample, sequenced-pool |
| **Bounded lookup** — complete-or-nothing, bounded by choosing a cap | JSON, 413 above cap | `GENOME_MAP_HARD_CAP` | the two genome maps' JSON form |
| **Unbounded lookup** — complete-or-nothing, no natural bound | columnar body, no cap | buffered Parquet | the two genome maps' Parquet form |

A columnar body is admissible only when all three hold: the read is
complete-or-nothing, it has no bound the data can be trusted to respect, **and the
data plane cannot resolve its columns**. If the columns live in the lake it is a
Flight ticket, with no exception. `routes/_helpers.py` (`cap_rows`) draws the
listing-vs-lookup line in prose.

The genome map's row set is `export_member_genome`'s widened with the genome
columns, deliberately: the compute side consumes that Parquet and the client
consumes this map, so the two must not disagree about which features have
genomes. The label map is the alignment mint's sibling by the same reasoning —
same cohort shape, same `Tier.VIEWER` all-or-nothing gate, same refusal wording,
same access-checked-first ordering. Two answers to "may this caller read this
sample" is the drift that ends with one surface advertising what the other
refuses.

### The client-side feature table

`qiita feature-table build` composes the primitives above into a genome-keyed (OGU)
feature table **on the caller's own machine**. The division is the point: the control
plane authorizes, mints public identifiers, and signs tickets; the data plane streams
rows; the analytic, the relabel, and the write run in the client's own DuckDB under the
caller's own credentials. **The table itself is computed nowhere else and stored
nowhere** — it is a derived artifact on the caller's disk, not a resource this system
holds. (The `export_id`s naming its samples *are* persisted, in Postgres, because they
are promises: see the map section above.)

```
alignment slice  ───Flight DoGet (projected)──┐
reference lengths ──Flight DoGet (whole ref)──┤
reference taxonomy ─Flight DoGet (whole ref)──┤──> coverage filter ──> woltka_ogu
reference phylogeny Flight DoGet (whole ref)──┤                            │
genome map ─────────REST─────────────────────>┤                            v
de novo placements Flight DoGet (--tree)─────>┤
exported identifiers REST (mint)─────────────>┘        exported features ──REST (mint)
                                                       exported processing REST (mint)
                                                                           │
                                                         relabel + shear <─┘
                                                                           v
   bundle: table (Parquet | BIOM) + .exported-identifier.json + .manifest.json
                          + [.taxonomy.parquet] + [.tree.parquet]
```

**The row mint is downstream of woltka, not an input to it.** It is keyed on the genomes
the roll-up actually emitted, so a build never mints a permanent public handle for a row it
does not publish (`_published_genome_idxs`).

**The analytic is SQL text in the `qiita_common.analytic` package, shared with the
compute-orchestrator's `estimate_feature_table` job.** Two consumers run the same
analytic and must not disagree about it; they differ in where the inputs come from and
how the result is written — which is why the package owns no connection and no
streaming. Both gate the de novo arm on the same CheckM rows, which this pipeline reads
by streaming each run's genome map and `bin_quality` rows on the tickets
`POST /assembly/{prep_sample_idx}/{processing_idx}/genome-map/doget` signs, matched by
`qiita_common.denovo_genome_quality`.
Its docstrings are the single copy of *why* each step is shaped as it is; this section is the map, not a second copy. What a reader of the pipeline needs to know is that seven of
its properties are load-bearing rather than stylistic, and each is enforced and
explained at exactly one place:

| Property | Enforced at |
|---|---|
| the coverage survivor set joins **before** woltka, not after its output | `ogu_input_table_sql` |
| a CIGAR gate filters the coverage calculation as well as the counts | `gated_alignment_table_sql` |
| the relabel precedes the write and is what makes BIOM writable at all | `LABELED_SCHEMA`, `labeled_relation_sql` |
| the coverage scope rides the *relation name*, so a scope mismatch is a bind error | `_SURVIVOR_TABLES` |
| a genome speaks through its lowest **classified** member, not its lowest | `genome_representative_taxonomy_select_sql` |
| the tree's **tips are renamed before the shear**, not its output after | `shear_input_statements` |
| the de novo genomes are **inserted as tips before the shear**, into the renamed tree | `resolved_tree_sql` |

The taxonomy and tip-rename rows are what make the optional companions — `--taxonomy` and `--tree` —
joinable to the table rather than merely shipped beside it: all three artifacts are
named from the one `exported_feature` mint, so `feature_id` is the join key across the
bundle. The taxonomy reduction is shared with the shard planner, which must not tile a
genome under one lineage while the client publishes another; the tree's shear is
miint's `shear_tree`, which is also the answer to why `reference_phylogeny` has no
exclusion-aware `_visible` view (see *Phylogeny and Placements*).

Two consequences worth stating here, because neither is visible from any single site:

- **Narrowing the cohort changes the table rather than filtering it.** Breadth of
  coverage is measured over the cohort, so the cohort is part of the scientific
  question — which is also why the ticket mint is all-or-nothing rather than narrowing
  to what the caller may read.
- **Every check in the recipe exists because its failure mode is a table that looks
  right**, not one that errors. The SQL that would publish such a table is unreachable
  without the check having run: the builders take a clearance object only the check
  produces, so "diagnose before you act" is a type constraint rather than a convention.
- **A build writes a bundle, not a file, and the bundle is all-or-nothing.** Its three
  fixed members are the table, the identifier map, and the manifest; `--taxonomy` and
  `--tree` add a fourth and fifth. A failure part-way unlinks every member, including
  ones already committed (`_common.commit_partials`), because a bundle missing the map
  is a table nobody can read and a bundle missing the manifest is one nobody can
  reproduce — coverage filtering makes the table a function of the whole cohort, not
  only of the samples in it, which is why the manifest is a member rather than a flag.
- **A cohort can span pools and a similarity group, and is then read in parts.** Each
  prep_sample is resolved (`POST /definition-group/resolve`) in `--alignment-idx`'s
  group. A prep_sample that is incomplete or not processed stops a build over a cohort
  named with `--prep-sample-idx`, which is never narrowed; the default cohort leaves it
  out, lists it on stderr and records its `export_id`, state and reason under the
  manifest's `table.left_out`, and a default cohort with nothing processed is refused. The prep_samples are read per resolved alignment, one part
  each, and the parts' DoGet streams are chained into one staged relation
  (`staged_streams`), so the analytic runs once over the whole cohort. The manifest
  carries one `export_processing_id` per part and maps each prep_sample's `export_id`
  to its part's handle; the de novo arm's parts are recorded the same way. Each
  prep_sample's two arms are on one mask; the two alignments the caller names may be
  on two masks of one group.

Client half: `qiita_control_plane.cli.user.feature_table`, with `cli.user.alignment` for
the discovery reads that yield an `alignment_idx`. The reference is read out of the
alignment's own `params` rather than taken as a flag, so a caller cannot fetch the
genome map for a different reference than the alignment used — and those `params` are
verified against the digest the server reported for them (`_alignment_summary`) before
anything is read off them, because the manifest cites that digest as the processing's
reproducibility key.

### The stored-value feature table

`POST /feature-table` (and `qiita feature-table select`, which writes what it answers)
serves the other kind of feature table: one whose values a run already stored, one per
(processed sample, feature), so the table is a selection rather than a computation. The
methods that store values this way are `SOURCES` in `stored_feature_table.py`; amplicon
is one. The request names a method, its parameters and a cohort, never a run; the
control plane chooses the method's matching runs. Because nothing has to be computed
over the cohort, it reads the values over Flight, relabels them in its own DuckDB
through the same `qiita_common.analytic` relabel the client-side table uses
(`ft.FEATURE_AXIS` here, `ft.GENOME_AXIS` there), and answers one Arrow IPC stream: a
row per value carrying its feature's sequence and md5 and, when the request names a
reference, its lineage under it, with the columns (JSON) and the row count in the
schema's metadata (`qiita_common.feature_table_stream` says how a reader knows it is
whole). Authorization and the identifier mints are the ones described above. The
values ticket is not one alignment run: it names the cohort's runs and prep_samples as
two lists (`amplicon_cohort_where` in `query.rs`), which the data plane applies
independently, so the control plane keeps only the cohort's own (run, prep_sample)
pairs (`stage_cohort_values`). The lineage tickets are scoped to the reference and a chunk
of the table's features each. The CLI writes the bundle, BIOM included, with `feature-table
build`'s writer. Narrowing the table by that lineage (`--classified-only`) happens on the
caller's machine, from the table it downloaded: the answer is the cohort's whole table,
and which features to keep is a choice that the caller can change without asking again.
