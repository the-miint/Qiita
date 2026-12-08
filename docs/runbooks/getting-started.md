# Getting started (runbook)

**For:** anyone bringing a sequencing run into Qiita for the first time. It ends
with the run's reads stored in Qiita and a job you can watch — one for the whole
run on Illumina, one per prep_sample on PacBio. Read masking (host-filtering and
the rest), alignment and feature tables come after this and are covered elsewhere.

Steps 0 through 4 need nothing but your own account, except preparing the
preflight for submission at the end of step 4, which needs a `wet_lab_admin`
account, as step 5 does — step 5 names a folder on the sequencer's filesystem, and
naming one is reserved. If you do not have that account, hand both of those to
someone who does.

**Do the steps in order.** The submit reads a **preflight file** — the sheet
describing your run — and for every row in it looks up a biosample and a study that
must already be in Qiita. It matches them on their identifiers — accessions or
the export IDs Qiita assigns — and if it cannot find one it tells you which and
stops without creating anything. So the study comes first, then its biosamples,
then a preflight file naming both by those identifiers, then the submit.

You build the preflight file yourself, outside Qiita, and can then have Qiita
create and link the biosamples for its extraction blanks (step 4).

Examples use `https://qiita-miint.ucsd.edu/` — substitute your own site, its
paths, and its protocol numbers. You need an account: sign-up is by invitation,
and logging in goes through your site's identity provider, which has to give
Qiita your email address.

## 0. Get the CLI and log in

Qiita has no web interface. Everything below is the `qiita` command, which has to
be installed and on your `$PATH`.

On a shared analysis host it is usually installed already; if `qiita` is not found,
ask your operator for its path and run it by that path. To install it on your own
machine you need a git clone of the Qiita repository, and then
`uv tool install ./qiita-control-plane` from the top of it — ask your operator
which revision your site is running. Do not put `uv run` in front of a `qiita`
that someone else installed: it tries to reinstall the project and fails.

```bash
export QIITA_CONTROL_PLANE_URL=https://qiita-miint.ucsd.edu/
qiita login
```

This opens your browser to log in, then writes your access token to
`~/.qiita/token`, readable only by you. Later commands pick it up from there.

It needs a browser **and** the `qiita` command on the same machine, so it cannot
finish over SSH, on a cluster login node, or in CI — a browser on your laptop
would send the token back to your laptop, not to the machine you are typing on.
If that is where you are working, see *Working on a remote machine* below.

Set `QIITA_CONTROL_PLANE_URL` in every shell you use `qiita` from. Logging in
saves your token but not the address of the site, and with no address the command
talks to your own machine instead — where nothing is listening. The examples
below assume you have set it.

Tokens expire, and are revocable. If a command that worked yesterday comes back
`401`, that is what happened: run `qiita login` again (or re-copy the token, if
you are working from a remote machine).

### Working on a remote machine

Log in once where you do have a browser, then carry the token across:

```bash
# On your laptop, once:
qiita login && cat ~/.qiita/token

# On the remote machine:
export QIITA_CONTROL_PLANE_URL=https://qiita-miint.ucsd.edu/
export QIITA_TOKEN='<paste the token string>'
qiita whoami          # no login needed here
```

The token is what identifies you, whatever Unix account you are using — so
`sudo -u qiita env QIITA_TOKEN=… qiita …` still acts as you.

Most commands print their result as JSON, so you can pull out an identifier with
`| jq -r .study_idx` and similar. A few print for reading instead of parsing —
`qiita ticket logs` prints a job's output as-is, and so do `feature-table build`
and `reference export`.

## 1. Fill in your profile (once)

Qiita will not create studies or biosamples for you, or issue you a token, until
your profile has an affiliation, an address and a phone number. Logging in does
not check, which is why you can do it after logging in.

```bash
qiita profile set \
    --affiliation "Knight Lab" \
    --address "9500 Gilman Dr, La Jolla, CA 92093" \
    --phone "+1-858-555-0100"
```

Set all three together — the profile only counts as complete when none is blank.
`--orcid` and `--receive-processing-emails` / `--no-receive-processing-emails`
are optional.

## 2. Create the study

```bash
STUDY=$(qiita study create \
    --title "My first study" \
    --bioproject-accession PRJNA123456)
STUDY_IDX=$(jq -r .study_idx <<<"$STUDY")
STUDY_EXPORT_ID=$(jq -r .export_entity_id <<<"$STUDY")
```

`qiita study create` prints the new study as JSON. The example keeps its `study_idx`
and its `export_entity_id`, a value such as `QS12` that Qiita assigns; later commands
name the study by one or the other.

`--bioproject-accession` is one way a preflight can name this study; step 4
lists them all. No two studies may share an accession.

BioProject accessions can come *only* from registering with NCBI BioProject. Do not invent
one: an accession is a handle someone reading your published data will try to resolve,
and a made-up value resolves to nothing. The *identical* string then goes into the
preflight file.

The study is yours: you can do everything below on it without anyone granting you
access. To let someone else in, they log in to Qiita once, then:

```bash
qiita study access grant --study-idx "$STUDY_IDX" --email colleague@example.org --tier member
qiita study access list --study-idx "$STUDY_IDX"
```

`--tier` is `viewer`, `member`, or `admin`; creating biosamples, prep_samples or
sequenced_samples in the study needs `admin`. `qiita study access set-tier` and `revoke` take
the `--principal-idx` that `list` shows. Who can change which rows is in
[`auth.md`](../auth.md) under *Study access*.

## 3. Create the biosamples

A biosample record represents the physical sample itself, independent of any sequencing.
`qiita biosample bulk-create` creates one per row of a TSV file, all in one
all-or-nothing request, and `qiita biosample create` creates one per command. The
elements below are relevant to both.

Putting biosamples into a study you do not own needs `admin` access on it, granted with
`qiita study access grant` by one of the study's admins or by a `wet_lab_admin`.

### What each biosample carries

#### Owner's biosample name

Each biosample carries an owner's biosample name — your own name for it, such as
`SAMPLE-1` — stored under a study-specific field that you name (for example `sample_id`)
and that is created for you automatically. This is the name to match your own records.
It does not travel with the biosample: someone reading the biosample on its own sees
only the shared metadata, but anyone with `member` access or above on *this study* sees
it, so keep any personally identifying information out of it.

#### Identifiers and checklist

`biosample_accession`, `ena_sample_accession`, `matrix_tube_id` and
`metadata_checklist_name` are reserved names. `biosample_accession` and `matrix_tube_id`
are identifiers that a preflight row can name a biosample by (step 4 lists all of
those), `ena_sample_accession` holds the biosample's ENA sample accession, and
`metadata_checklist_name` names the ENA checklist the biosample follows. They need no
field set up first. `biosample_accession` comes from registering with NCBI BioSample, so
follow the same rule as above for `bioproject_accession`: do not invent one.

#### Metadata

Every other value is metadata, stored under a field that must already exist: a
global Qiita field, or one you created for this study. A name that matches no field
is an error, not a new field, and the value is parsed into the field's data type.

The global fields `host taxon id` and `qiita sample type` need care. `host taxon id`
names the host, and is left out when the biosample has no host (such as for an
environmental biosample). It takes an NCBI taxonomy id — the number, not the name —
matched against the NCBI Taxonomy your site has loaded. How much that covers is a
per-site choice: a deploy starts with a small seeded set (`9606` human, `10090` mouse, a
few metagenome taxa), and an operator can load a full NCBI release, after which the
whole taxonomy is accepted. An id your site does not have is refused, and there is no
self-service way to list or add one — ask your operator. A blank or other control is
marked by a `control_*` term in the global `qiita sample type` field, which makes it a
control whatever its `host taxon id`.

Extraction blanks need no biosample from this step if you prepare the preflight with
`qiita run-preflight presubmit` in step 4 and the file has no other control type,
because the command creates one for each blank that has none. Every other control
type, and every row of the standard sample type, still needs a biosample: one
created here, or an existing one linked to this study (step 4).

To record a value no global field covers, add a field of your own to the study
before you create the biosamples that use it:

```bash
qiita biosample create-field \
    --study-idx "$STUDY_IDX" \
    --display-name "collection depth m" \
    --data-type numeric
```

`--data-type` is one of `text`, `numeric`, `boolean`, `date` or `terminology`, and
the display name you give is the name you then use for the field's values.

### Add many biosamples at once (usual approach)

Provide a tab-separated file with a header row and one biosample per row:

```text
sample_id	biosample_accession	collection depth m	host taxon id
SAMPLE-1	SAMN0000001	1.5	9606
SAMPLE-2	SAMN0000002		9606
```

- One column, under any header you choose (for example `sample_id`), holds the
  owner's name for each biosample. Every row needs one.
- A column headed with one of the reserved names sets that value. If the study has a
  study field with the same name as a reserved name, that field cannot be set with
  this command.
- Every other column is metadata: its header is the field's display name, and each
  cell is that biosample's value. With `--global-internal-names`, a header that names
  a global Qiita field must use that field's internal name; a study field is still
  named by its display name.
- A blank cell leaves that value unset for that biosample, as `SAMPLE-2` does with
  its depth; the cell's tab is still there, so every row has one cell per column.
  Spaces around a header or a cell are ignored.

To import the contents of this file, run

```bash
qiita biosample bulk-create \
    --study-export-id "$STUDY_EXPORT_ID" \
    --tsv-file biosamples.tsv \
    --owner-biosample-id-field-name sample_id \
    --output created.tsv
```

`--owner-biosample-id-field-name` specifies the name of the column holding the
owner's biosample name. In any letter case, that name cannot be one of the command's
output column names (`biosample_idx`, `export_entity_id`) or one of the reserved
names. To use one of these names for the study field that holds the owner's biosample
name, create the biosamples one at a time with `qiita biosample create`, described below.

The example names the study by the `STUDY_EXPORT_ID` kept in step 2. You can name it
by the `STUDY_IDX` kept there instead, by passing `--study-idx` in place of
`--study-export-id`.

The command writes a TSV of the biosamples it created, in the file's row order, to
the file that `--output` names. That file must not already exist, and it is written
only when the command succeeds:

```text
sample_id	biosample_idx	export_entity_id
SAMPLE-1	1041	QB517
SAMPLE-2	1042	QB518
```

The request is all-or-nothing: if any row is refused, nothing is created, and the
error names the row, counting the first row after the header as 0. A file is
limited to 2,000 rows and 25,000 metadata values; split a larger one into several
files and run the command once for each.

### Add one biosample at a time (alternate approach)

`qiita biosample create` takes the owner's biosample name as
`--owner-biosample-id-value`, each reserved value as its own flag
(`--biosample-accession` and so on), and each metadata value as
`--metadata "NAME=VALUE"`, repeated as needed. It prints the created biosample as JSON:
its `biosample_idx` and `export_entity_id`, and the study field that holds its owner's
biosample name (`owner_id_biosample_study_field_idx`, with
`owner_id_biosample_study_field_created` saying whether this call created that field).
The example keeps the `biosample_idx`:

```bash
BIOSAMPLE_IDX=$(qiita biosample create \
    --study-idx "$STUDY_IDX" \
    --owner-biosample-id-field-name sample_id \
    --owner-biosample-id-value SAMPLE-1 \
    --biosample-accession SAMN0000001 \
    --metadata "host taxon id=9606" | jq -r .biosample_idx)
```

## 4. Build the preflight file

The preflight file is a [kl-run-preflight](https://github.com/the-miint/kl-run-preflight)
SQLite file describing one sequencing run — its plates and their rows, its projects
and the barcodes or indices for the platform.

How you get the preflight file depends on the run:

- **A run prepped with a preflight file.** Whoever prepped the run produces the
  file, and sets its project and biosample identifiers (see "What Qiita takes
  from it" below) while building it. You use that file as it is.
- **A legacy run.** A legacy run has no preflight file; it has a legacy
  samplesheet CSV instead. You build the preflight file yourself by running
  `qiita run-preflight convert-legacy` on that CSV (see "Building a preflight for
  a legacy run" below).

Either way, a `wet_lab_admin` then usually runs `qiita run-preflight presubmit` on
the preflight file before the run is submitted. That command checks the file
against Qiita, links or creates the biosamples for its extraction blanks, and
writes the identifiers it finds or creates into a copy of the file, which is the
copy you submit (see "Prepare the preflight for submission" below, which also
says when the command cannot be used).

### What Qiita takes from it

| From the preflight file | Has to match |
|---|---|
| each row's `biosample_accession`, `biosample_export_entity_id` and `matrix_tube_id` | a biosample you created in step 3, or one that `qiita run-preflight presubmit` created for an extraction blank |
| each row's project `bioproject_accession` and `study_export_entity_id` | a study you created in step 2 |
| any extra projects on the plate (controls only) | further studies that row's biosample is already linked to, or that `qiita run-preflight presubmit` links it to |

The export IDs are assigned by Qiita: `export_entity_id` in the output of
`qiita study create`, `qiita biosample bulk-create` and `qiita biosample create`.

To get the biosamples' export IDs later from your own identifiers, `qiita biosample
lookup` reads a column of your TSV file (here the owner's biosample names) and writes
each row's value and the biosample's `export_entity_id`, one row per input row in the
same order:

```bash
qiita biosample lookup \
    --study-export-id "$STUDY_EXPORT_ID" \
    --tsv-file biosamples.tsv \
    --unique-field-name sample_id \
    --output export-ids.tsv
```

Every project a row names must already be among its biosample's studies. A
biosample starts out linked only to the study it was created in, so a biosample
created for one project but named by a row under another, or a control that names
several projects, needs a link to each of the others first. `qiita run-preflight
presubmit` (below) makes the links an extraction blank needs to its plate's
projects; you make every other link by hand:

```bash
qiita biosample link --study-export-id "$OTHER_STUDY_EXPORT_ID" --biosample-idx "$BIOSAMPLE_IDX"
```

`OTHER_STUDY_EXPORT_ID` is the other study's `export_entity_id`, kept from its
`qiita study create` output as in step 2; `--study-idx` takes its `study_idx` instead.
A link that already exists is reported and left as it is.

To link many biosamples into a study at once, list them in a column of a TSV file,
headed by the identifier kind (`export_entity_id` unless `--key` names another):

```bash
qiita biosample bulk-link \
    --study-export-id "$OTHER_STUDY_EXPORT_ID" \
    --tsv-file controls.tsv
```

The request is all or nothing: if any value cannot be linked, the command lists every
such value and links none; fix those values before running it again. An
`http error 503` also links none, but its cause is temporary, not a problem with the
file: for example, someone changed a named biosample's identifier while the command
ran, so Qiita could not be sure that each value still named the biosample it had
looked up. Run the same command again, unchanged.

Linking needs `admin` access on that study and ownership of each biosample linked; a
`wet_lab_admin` needs neither.

Each biosample and project needs at least one of its identifiers. Every one that
is set must name something in Qiita, and they must all name the same biosample or
study; otherwise the submission is refused before anything is created.

A row's project is the one set on the row itself, or, if it has none, its plate's
main project.

Qiita refuses the file outright — before creating anything — if:

- The file does not describe exactly one run — zero runs is refused as well as
  two. This is checked first.
- A row of the standard sample type has no project, or a control row has one.
  The preflight file's two control types — an extraction blank and a
  KatharoSeq positive control — both take their project from the plate, which is
  why neither may carry one of its own. Every other control, including any that
  belongs to one project, is a standard row with that project set. This is
  checked before the identifiers, so it is the only error you see until it is
  fixed.
- A row's biosample, or a project it needs, has none of its identifiers set.
  The preflight format allows them to be empty, so a file that is perfectly
  valid otherwise can still be unusable here. This is the common one.
- There are no usable rows left — rows marked `do_not_use` do not count.

Those are the checks on the file's *contents*. A file Qiita cannot read at all
— not a regular file, empty, or not a preflight database — is refused before
any of them.

### Building a preflight for a legacy run

Only a legacy run needs this step. A legacy run has no preflight file of its own;
instead, it has a legacy samplesheet CSV, which describes the whole run, with its
plates, projects and per-row detail. (That CSV is not `SampleSheet.csv`, the
narrow file that bcl-convert consumes; run_preflight *emits* that one.) To get a
preflight file for a legacy run, you run `qiita run-preflight convert-legacy` on
its legacy samplesheet CSV.

The command needs to know which Qiita study each project in the CSV belongs to,
because Qiita finds each project's study through an identifier in the preflight
file (see "What Qiita takes from it" above), and the legacy CSV carries none of
those identifiers. You give it that with one `--project-study-export-id` flag
per project. Each flag pairs the project's name, written exactly as it appears in
the CSV, with the `export_entity_id` of the study you created for that project in
step 2. For a run with two projects, `KnightLab_Run1` and `KnightLab_Run2`, whose
studies have the export IDs `QS1` and `QS7`, the command is:

```bash
qiita run-preflight convert-legacy ./run.csv --output ./preflight.db \
    --project-study-export-id KnightLab_Run1=QS1 \
    --project-study-export-id KnightLab_Run2=QS7
```

The command runs entirely on your machine and sends nothing to Qiita. It converts
the CSV into a preflight file, sets each project's `study_export_entity_id` in it
to the export ID you gave, writes the file to the path `--output` names, and
prints that path as JSON. `--output` must name a file that does not exist yet;
the command does not overwrite anything.

Every project in the CSV must be given an export ID. If you leave a project out,
or a `--project-study-export-id` names a project that is not in the CSV (for
example, because of a typo in the name), the command lists every such project
and writes no file. Correct the flags and run it again.

The command does not set any biosample identifiers. If the file's only controls
are extraction blanks, you do not need to set them yourself: running `qiita
run-preflight presubmit` with `--check-legacy-sample-name` on the file fills them
in for you, as long as the biosamples for its standard rows have been added to
the Qiita database first (step 3), and each row's study has a field named
`sample_name` whose values are unique within the study (see "Prepare the
preflight for submission" below). A legacy run whose file has any other control
type, such as a KatharoSeq positive control, is not yet supported for Qiita CLI
users.

### Prepare the preflight for submission

Once the preflight file has its identifiers set, a `wet_lab_admin` (or above) can
have Qiita check the file and fill in its extraction blanks, as shown below. Note that for a file built
from a legacy run with `qiita run-preflight convert-legacy`, only the project
identifiers are set, so add `--check-legacy-sample-name` to the command below; it
fills in the rows' biosample identifiers, as described further down this
section.

```bash
qiita run-preflight presubmit ./preflight.db --output ./preflight-with-export-ids.db
```

The command sends the file to Qiita, which, in one all-or-nothing step:

- links each extraction blank whose identifiers name an existing, unretired
  biosample to the studies of all the projects on its plate, where that link is
  missing;
- creates a biosample for each extraction blank that has no identifier, or only a
  `matrix_tube_id` that no biosample has, linked to those studies and marked as a
  blank, with the tube id if it had one;
- checks that each row of the standard sample type names an existing biosample, and
  changes nothing in Qiita for it.

The command writes the file back, with the `biosample_export_entity_id` of each
biosample it created or found by sample name filled in, to the path `--output`
names, and prints that path and any warnings as JSON:

```text
{
  "output": "preflight-with-export-ids.db",
  "warnings": [
    {
      "item_id": "input_sample_idx=12;run=…;plate=…",
      "message": "sample_name 'SAMPLE-9': is flagged do-not-use, so presubmit leaves it out"
    }
  ]
}
```

A warning names a row marked `do_not_use`, which is skipped, or a study that a
control's biosample was not linked to because that biosample is retired. Neither
stops the command. `--output` must name a new file; the command does not overwrite
anything, including the file you sent.

If anything cannot be resolved — a project or biosample identifier that names
nothing, a control type Qiita has no template for, two blanks to be created that
share a `matrix_tube_id` — the command lists every problem and Qiita changes
nothing. Only extraction blanks can be created this way. A file with any other
control type, such as a KatharoSeq positive control, lists that control as a
problem. A legacy run with such a file is not yet
supported for Qiita CLI users (see "Building a preflight for a legacy run").

A preflight built from a legacy samplesheet usually has no biosample identifier on
its rows. With `--check-legacy-sample-name`, the command finds each such row's
biosample by its sample name, in a field named `sample_name` that is unique within
its project's study. It then writes that biosample's `biosample_export_entity_id`
into the output, so the file needs no hand-editing before you submit it. This
lookup is for preflights built from legacy samplesheets, and will be retired once
preflights are built natively.

If you need to run the command again before submitting, run it on the file it
wrote, never on the original: the original's blanks with no identifier would each
get a second biosample. Submit the file from the last run. Do not run the command
on a file you have already submitted, because submitting its output would give the
run a second pool.

### Submit the same file every time

Qiita recognizes a pool by the exact contents of the preflight file you submit. If
you prepared the preflight with `qiita run-preflight presubmit`, that is the file
its `--output` wrote.
Submitting only reads the file — it never changes it, so a copy you cannot write
to is fine — and a retry that sends the same file lands on the same pool.

If you change the file after submitting it — to correct an identifier, say — a
re-submit under the same file name is refused: the run already has a pool under
that name, with different contents. The refusal names two ways out. If it is the
same pool, submit the file as it was the first time. Renaming the file is for a
genuinely separate pool; doing it here gives the run a second pool for the same
biosamples, and removing that needs an operator.

So keep the file exactly as you submitted it, for as long as you might need to
submit it again.

## 5. Submit the run

Both commands need a `wet_lab_admin` account. Run either from anywhere that can
reach Qiita: Qiita opens the run folder itself to read what it needs, so your own
machine does not have to see it. What you type is the path *as the cluster sees
it* — it is stored as given and re-opened on a compute node later.

Your site allows run folders only under certain directories. A path outside them
is refused at your terminal, listing the ones that are allowed, instead of being
accepted and failing inside a job hours later. Ask your operator which they are.
The preflight file is the exception: `--preflight-blob` is read off the machine
you are typing on and sent with the request, so that one does have to be local
(step 4).

Choose the protocol for the run. It is applied to every prep_sample and **nothing
checks it against the platform**, so a wrong number here silently mislabels the
whole run:

```bash
qiita prep-protocol list
```

### Illumina

```bash
qiita submit-bcl-convert \
    --bcl-input-dir /sequencing/250520_M05314_0001_000000000-ABCDE \
    --preflight-blob ./preflight-with-export-ids.db \
    --prep-protocol-idx 1
```

The run's name and instrument model are read out of the run folder, so there are
no flags for them. One command creates the run, the pool and one prep_sample per
preflight row, then queues the demultiplexing job. Re-running is safe: it reuses
what it already made and adds only what is missing.

Each prep_sample is labeled with the identifier the preflight file gives its
row, which is also the prefix `bcl-convert` puts on that prep_sample's FASTQ
files — so you can tell from a filename which one it belongs to. It is not the
row's position in the sheet, so read it off the file rather than counting.

### PacBio

`qiita submit-pacbio-ingest` takes a run folder that is already demultiplexed and
queues one job per prep_sample, finding each one's BAM by its barcode. Before your
first PacBio run on a site, read [`pacbio-ingest.md`](pacbio-ingest.md): it
covers the flags Illumina does not have, which protocol to choose, and why
`pool-completion` never calls a PacBio pool finished.

### Retrying, and what `--force` is for

**What to retry depends on what failed.**

- **The command failed at your terminal:** run it again unchanged. It reuses the
  run, pool and prep_samples it already made and creates only what is missing.
  On Illumina it then refuses to queue demultiplexing again if that already
  completed; on PacBio it queues a job only for the prep_samples whose reads are
  not loaded yet and whose job is not still running, and reports the rest as
  `skipped`.
- **A job it queued failed:** re-drive that job with `qiita ticket run <idx>`
  (step 6), which resumes it at the first unfinished step. Running the command
  again instead queues a new job, which may stop and tell you to re-drive the
  failed one.

`--force` is not how you retry, and on Illumina it is the one thing here that can
damage what you already have.

It gets a submission past a single refusal: on Illumina, submitting again over a
run whose demultiplexing already completed is refused, and `--force` waives that.
It needs a `wet_lab_admin` account. The PacBio command has no `--force`: it
skips a prep_sample whose reads are already loaded rather than refusing the
submission, and loading them again on purpose goes through removing the pool.

When would you want it? Only when you mean to store the run's reads a second
time — nothing in this guide needs that, and the next paragraph is why.

**On Illumina, forcing stores the run's reads a second time.** The re-run finds
each prep_sample's reads already staged from the first run and files them again;
nothing removes the first copy, and nothing merges them. So if what you want is
to load the run's reads afresh, `--force` is the wrong tool — the pool has to go
first. That is `qiita delete-sequenced-pool --force`, which needs a `system_admin`
account, so it is a request you make rather than a command you run. It carries its
own `--force` for a separate reason: the finished job that refused your submission
blocks the delete too. And it takes the whole pool with it — every prep_sample,
their stored reads, and their study links.

On PacBio a re-submit skips each prep_sample whose reads a completed job already
loaded, so nothing is stored twice.

## 6. Watch it run

```bash
qiita ticket list --active
qiita ticket status <idx>
qiita ticket logs <idx> --step-index 0
qiita ticket run <idx>        # re-drive a failed job, resuming at the first unfinished step
qiita ticket redrive --sequenced-pool-idx <pool>   # list your failed jobs in the pool; --execute re-drives each
qiita pool-completion --sequencing-run-idx <run> --sequenced-pool-idx <pool>
```

A job goes `pending` → `queued` → `processing` → `completed`. Three other endings
are possible. `no_data` means the job ran fine and there was nothing to store —
ordinary at plate scale, where a blank, a no-template control or a well that
failed to yield gives no reads — and you can resubmit it later if that was a
surprise. `cancelled` means somebody stopped it; `qiita ticket run` restarts it.
`failed` comes with the reason and the step it failed at, and the reason says what
to do next. A job that fails on a transient problem, such as a node failure or running out
of memory, is retried automatically; other
read-loading failures are re-driven with `qiita ticket run`, or many at once with
`qiita ticket redrive`, which takes the `ticket list` filters, prints what it
selected, and re-drives them one at a time only with `--execute`, with at most
`--max-inflight` of them running at once (default 8; `--rate` adds seconds between
them). A job whose workflow lost or renamed a step it already ran cannot be
re-driven: `/run` refuses it naming that step, and it is resubmitted instead. A job
under a deprecated mask is refused too. The ones that
cannot be re-driven end in removing the pool, which only an
operator can do — so take the reason to yours;
[`fastq-to-parquet-retry-recovery.md`](fastq-to-parquet-retry-recovery.md) is the
page they will work from.

## Not covered here

- **What happens to the reads next** — read masking (host-filtering among it),
  alignment and feature tables: `qiita submit-host-filter-pool`, `submit-block-mask-pool`,
  `submit-align-pool`, `feature-table build`.
- **Loading reference databases** — reserved for `wet_lab_admin` and above;
  everybody else uses the references already loaded.
