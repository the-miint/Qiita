# Rapid 16S amplicon (runbook)

> **Status: OUTLINE.** Headings and the intended shape are here; the step-by-step
> detail is filled in once the workflow has run end-to-end on a real deploy. The
> workflow *contracts* live in the YAML `description:` blocks
> (`workflows/golay-demux/1.0.0.yaml`, `workflows/golay-demux-fastq/1.0.0.yaml`,
> `workflows/amplicon/1.2.0.yaml`) — this
> runbook is the operator/analyst playbook, not the contract.

**For:** whoever processes an EMP-style 16S run — Golay-barcoded, with no
per-prep_sample Illumina indices (a prep_sample's identity is a Golay barcode in the
index read). Two workflows run in sequence: `golay-demux` (bcl-convert with a
dummy sheet, then Golay demux → `read`) then `amplicon` (denoise → ASV
`feature_idx` + counts). A run that has its multiplexed FASTQs but no BCL folder
(one carried over from legacy Qiita) takes `golay-demux-fastq` in place of
`golay-demux`; see [FASTQ mode](#fastq-mode-a-run-with-no-bcl-folder). Auth and the general CLI flow are not repeated here —
see [`getting-started.md`](getting-started.md).

## Prerequisites

- _(TODO)_ A SortMeRNA 16S database loaded as an ACTIVE `sequence_reference`; the
  `amplicon` context names it as `"sortmerna_reference": {"name": …, "version": …}`. (The
  Golay decode cloud is **not** a prerequisite — it is generated in-job.)
- That reference's SortMeRNA index, built by a system_admin:
  `qiita ticket submit --action-id build-sortmerna-index --action-version 1.0.0
  --scope-target-json '{"kind": "reference", "reference": {"name": "<name>", "version": "<version>"}}'`.
  An amplicon ticket is refused at submit when its reference has no index, or has an
  index that another SortMeRNA version or seed length built; build it again after a
  miint update that changes SortMeRNA's version.
- _(TODO)_ For the derived ASV-reference-match feature table: the reference (e.g. GG2)
  loaded so its `reference_membership` can be intersected with the ASV features.
  **The feature-table reader itself is not part of these workflows** — see the
  tracked follow-up.

## Where to run it

- _(TODO)_ The `qiita` console script in the deployed venv (as in the PacBio
  runbook). The submitter names a run id, not a path — the run folder is resolved
  server-side against `PATH_INGEST_ROOTS`.

## Submit golay-demux (ingest)

- _(TODO)_ `qiita submit-golay-demux --instrument-run-id <run id> --preflight-blob
  <sqlite> --prep-protocol-idx <n> [--index-reads-not-rc]`. The CP resolves the run folder from the run
  id and reads the instrument identity from its RunInfo.xml. bcl-convert runs with
  a dummy sheet (every decodable read to Undetermined, the Golay I1 emitted), then
  `golay_demux` demultiplexes on the Golay barcode. The per-prep_sample `barcode_map`
  roster is built from the preflight's `amplicon_sample` rows and submitted in
  action_context. Before running, the runner rebuilds the roster from the
  preflight stored on the pool and fails the ticket (bad input) if the submitted
  one differs in any prep_sample, barcode or orientation, or if the pool stores no
  preflight to check against; it then materializes it to a parquet (the
  orchestrator has no DB access). Loads per-prep_sample reads into `read`.
- Index-read orientation, `--index-reads-not-rc` and the orientation refusal: see
  [Barcode orientation](#barcode-orientation).

- To take the run straight on to ASV counts, chain the amplicon run:
  `--then-action-id amplicon --then-action-version 1.2.0 --then-context-json
  '{"trim": 150, "sortmerna_reference": {"name": "<name>", "version": "<version>"}}'`
  (the CLI sends the `sortmerna_reference_idx` the action takes). The control plane submits
  it, as you, on the same pool once demux completes. It is checked against the
  amplicon action when golay-demux is submitted; `GET /work-ticket/{idx}` on the
  golay-demux ticket shows the amplicon ticket it created
  (`follow_on_work_ticket_idx`) or why it was refused (`follow_on_error`).

## FASTQ mode: a run with no BCL folder

- `qiita submit-golay-demux --instrument-run-id <run id> --instrument-model <model>
  --index-reads <I1> --forward-reads <R1> [--reverse-reads <R2>] --preflight-blob
  <sqlite> --prep-protocol-idx <n> [--sequenced-pool-idx <legacy prep id>]
  [--index-reads-not-rc]`. No run
  folder is resolved: the run row records the run id and model as given, and the
  ticket is `golay-demux-fastq`, which runs `golay_demux` on the three files (gzip or
  plain) and registers the reads. The paths are absolute host paths and must lie
  under `PATH_INGEST_ROOTS`; the work-ticket route refuses any other (422).
- `--sequenced-pool-idx` creates the pool at the legacy prep's id (below 25,000).
  It is system_admin only; the CLI refuses it for anyone else before creating
  anything.
- Index-read orientation: see [Barcode orientation](#barcode-orientation).
- The roster check and the `--then-*` follow-on behave as for `golay-demux`.
- A pool takes one demux. A `bcl-convert`, `golay-demux` or `golay-demux-fastq`
  ticket on the pool (any version) refuses another of the three (409) while it is in
  flight, and once COMPLETED unless `--force` is passed, which stores the pool's
  reads a second time.

## Barcode orientation

Both `golay-demux` and `golay-demux-fastq`:

- `golay_demux` reverse-complements each I1 read and matches it against each
  prep_sample's barcode, itself reverse-complemented first when the pre-flight sets
  `barcodes_are_rc`; a flag that turns a barcode into a non-codeword fails the ticket
  ("barcodes decode to no Golay codeword"). For a run whose I1 reads are the codeword
  itself rather than its reverse complement, pass `--index-reads-not-rc`, and the
  demux matches each I1 read as read. The `index_reads_are_rc` docstring in
  `jobs/golay_demux.py` says why `barcodes_are_rc` cannot carry this.
- A ticket in the wrong orientation fails (bad input: "index reads match the roster's
  barcodes in the other orientation"), with the count of reads decoding to a roster
  barcode in each orientation and whether to resubmit with or without
  `--index-reads-not-rc`. The demux counts them before it assigns any read, on a bounded number of I1 reads, and
  refuses only at or above a floor of reads in the other orientation
  (`_ORIENTATION_CHECK_READS` and `_ORIENTATION_REFUSAL_MIN_MATCHES` in
  `jobs/golay_demux.py`). Without the check, index reads in the wrong orientation
  decode to no barcode or, within the correctable distance, to another prep_sample's
  barcode.
- In legacy Qiita AGP, the runs whose split-libraries parameters set exactly one of
  `rev_comp_mapping_barcodes` and `rev_comp_barcode` have I1 reads in codeword
  orientation: counting exact matches on the first 20,000 I1 reads of each of the 115
  AGP amplicon runs imported put every run of the 20 such preps (runs from 2013 to
  2015) in codeword orientation and every other run in the reverse-complement
  orientation.

## Submit amplicon (denoise)

- Who may submit: a wet_lab_admin or system_admin on any pool; a `user` on a pool that
  they created, or on one where they have `admin` on every study that its prep_samples
  in use (not retired, not flagged unavailable at ENA) are linked to. A pool with no
  prep_sample in use, or with one that is linked to no study, admits only its creator
  (and a wet_lab_admin or system_admin). An unknown pool is a `404`; every other refusal
  is a `403` that says who may submit.
- _(TODO)_ context: `sortmerna_reference` (named as above; the action receives it as
  `sortmerna_reference_idx`), `trim`. The pool's reads stream
  from the data plane at runtime (the runner
  stages nothing; the stream spills transiently to the job workspace). Writes
  `amplicon_membership` + the ASV sequence tables (reference-agnostic ASV counts).

## Re-runs

- A second submit of the same pool+workflow is refused once the first has COMPLETED
  (the same pool-level gate bcl-convert uses); `--force` (admin) is the escape. A
  `--force` re-run with the *same* denoise knobs resolves to the same
  `processing_idx`, and `amplicon_membership` is replace-keyed on
  `(prep_sample_idx, processing_idx)`, so the re-run replaces its own rows rather
  than doubling the counts.
- A chained follow-on is always submitted without `--force`, even when its parent
  was forced. Chaining amplicon onto a forced golay-demux re-run over a pool whose
  amplicon run already completed is therefore refused at completion (recorded in
  `follow_on_error`); submit that amplicon run by hand with `--force` instead.

## Deriving the ASV-reference-match feature table

- _(TODO — tracked follow-up, not in this PR)_ The feature table is derived on
  demand by intersecting `amplicon_membership.feature_idx` with a reference's
  `reference_membership`; it is never stored per-reference. This is an **exact ASV
  match** (identical sequence -> shared `feature_idx`), NOT the similarity-based
  "closed-reference" of classic OTU pipelines — the name is deliberately distinct
  to avoid implying a percent-identity clustering step that does not happen here.
