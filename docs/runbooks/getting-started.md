# Getting started (runbook)

**For:** anyone bringing a sequencing run into Qiita for the first time. It ends
with the run's reads stored in Qiita and a job you can watch — one for the whole
run on Illumina, one per prep_sample on PacBio. Read masking (host-filtering and
the rest), alignment and feature tables come after this and are covered elsewhere.
Step 7 is for a study admin or wet_lab_admin sharing prep_samples that are already
loaded with another group, through a study of its own.

Steps 0 through 4 need nothing but your own account, except preparing the
preflight for submission at the end of step 4, which needs a `wet_lab_admin`
account, as step 5 does — step 5 names a folder on the sequencer's filesystem, and
naming one is reserved. If you do not have that account, hand both of those to
someone who does.

**Do the steps in order.** The submit reads a **preflight file** — a SQLite file
describing your run's input samples, plates, and projects — and for every row
in it looks up the row's biosample and the study of each project the row belongs
to, which must already be in Qiita. It matches them on their identifiers —
accessions or the export IDs Qiita assigns — and if it cannot find one it tells
you which and stops without creating anything. So the study is created first,
then its biosamples, then a preflight file, and then the submit is run.

The preflight file comes from whoever prepped the run; for a legacy run, you
build it from the legacy samplesheet with `qiita run-preflight convert-legacy`.
Either way, Qiita can then automatically create and link the biosamples for its
extraction blanks and KatharoSeq positive controls (step 4).

Examples use `https://qiita-miint.ucsd.edu/` — substitute your own site, its
paths, and its protocol numbers. You need an account: on qiita-miint anyone can
create one from the sign-in page that `qiita login` opens (step 0), and verify
its email; if `qiita login` does not finish, run it again once the email is
verified. Logging in
goes through your site's identity provider, which has to give Qiita your email
address.

## 0. Get the CLI and log in

Qiita's web pages show your studies, your work tickets (rerun one that failed, or
dismiss it from "needs your attention"), who can see each of your studies, the
references, and "What can I run", besides signing in, the terms of use and your
settings ([`web-ui.md`](../web-ui.md) lists them). Bringing a run in is not among
them: every step below uses the `qiita` command-line program.
Run `qiita --help` to see whether it is installed. On a shared analysis host it
usually is; if the command is not found there, ask your operator where it is
installed and run it by that path. Do not put `uv run` in front of a `qiita` that
someone else installed: it tries to reinstall the project and fails.

To install it on your own machine you need `uv`, a tool that installs Python
command-line programs together with the Python version they need. `uv --version`
prints a version number if it is installed; if it is not, follow
[uv's installation guide](https://docs.astral.sh/uv/getting-started/installation/).
Then download Qiita's code and install the command from it:

```bash
git clone https://github.com/the-miint/Qiita.git
cd Qiita
uv tool install ./qiita-control-plane
```

Most `qiita` commands print their result as JSON. The examples keep an identifier
from that output in a shell variable with `jq`, a small program that pulls one
value out of JSON: `jq -r .study_idx` prints the value of the `study_idx` key.
Many machines do not have `jq`; `jq --version` tells you. If it is missing, install
it from [jq's download page](https://jqlang.org/download/). A few commands print
for reading instead of parsing: `qiita ticket logs` prints a job's output as-is,
and so do `feature-table build` and `reference export`.

Then log in:

```bash
export QIITA_CONTROL_PLANE_URL=https://qiita-miint.ucsd.edu/
qiita login
```

This opens your browser to log in, then writes your access token to
`~/.qiita/token`, readable only by you. Later commands pick it up from there.

The first time you log in, and again whenever Qiita's terms of use change, it
prints the link to the terms and ENA's access-and-benefit-sharing statement, and
asks you to accept them; accepting the terms confirms the statement. Until you
accept, Qiita refuses your other commands with a `403` that names
`qiita terms accept`, which you can run at any time instead of answering the
prompt. `qiita terms show` prints the full text of the terms, the statement and the
notice for people who use data from Qiita.

It needs a browser **and** the `qiita` command on the same machine, so it cannot
finish over SSH, on a cluster login node, or in CI — a browser on your laptop
would send the token back to your laptop, not to the machine you are typing on.
If that is where you are working, see
[Appendix A](#appendix-a-working-on-a-remote-machine).

Set `QIITA_CONTROL_PLANE_URL` in every shell you use `qiita` from. Logging in
saves your token but not the address of the site, and with no address the command
talks to your own machine instead — where nothing is listening. The examples
below assume you have set it.

Tokens expire, and are revocable. If a command that worked yesterday comes back
`401`, that is what happened: run `qiita login` again (or re-copy the token, if
you are working from a remote machine). A `403` naming `qiita terms accept` means
the terms changed since you accepted them: run that command.

## 1. Fill in your profile (once)

Qiita will not create studies or biosamples for you until your profile has an
affiliation, an address and a phone number. Logging in does not check, so do this
right after you first log in.

```bash
qiita profile set \
    --affiliation "Knight Lab" \
    --address "9500 Gilman Dr, La Jolla, CA 92093" \
    --phone "+1-858-555-0100"
```

Set all three together — the profile only counts as complete when none is blank.
`--orcid` and `--receive-processing-emails` / `--no-receive-processing-emails`
are optional, as are `--language`, `--color-scheme`, `--density` and
`--show-cli-commands` / `--no-show-cli-commands`: the web interface's Settings,
stored in your profile.

## 2. Create the study

```bash
STUDY=$(qiita study create \
    --title "Gut microbiome development in preterm infants during the first month of life" \
    --alias "NICU gut 2026" \
    --description "Weekly stool samples from 40 preterm infants in the UCSD NICU, collected from birth to day 28, for 16S rRNA and shotgun metagenomic sequencing." \
    --abstract "Preterm infants acquire their gut microbiota in an environment shaped by antibiotics, feeding regimen and hospital exposure. We follow how the community assembles over the first four weeks of life and how it differs between feeding groups." \
    --funding "NIH R01 HD000000" \
    --notes "Stool tubes are stored at -80 C, freezer B, rack 3.")
STUDY_IDX=$(jq -r .study_idx <<<"$STUDY")
STUDY_EXPORT_ID=$(jq -r .export_entity_id <<<"$STUDY")
```

`qiita study create` prints the new study as JSON. The example keeps its `study_idx`
and its `export_entity_id`, a value such as `QS12` that Qiita assigns; later commands
name the study by one or the other.

The values describe the study:

- `--title` (the only required one): the study's full title.
- `--alias`: a short name to recognize it by.
- `--description`: what was sampled, how, and why, in a few sentences.
- `--abstract`: the abstract of the study's paper or proposal.
- `--funding`: grant numbers or other funding sources.
- `--notes`: anything else for the people working on the study. Unlike the values
  above, it is never shown with the study's public view.
- `--bioproject-accession` and `--ena-study-accession`: the study's accessions,
  once it is registered with NCBI BioProject or ENA. These accessions can come
  *only* from registering with NCBI BioProject or ENA. Do not invent one: an
  accession is a handle someone reading your published data will try to resolve,
  and a made-up value resolves to nothing. No two studies may share an accession.
- `--default-tier`: leave it unset unless the study should be public. Unset, only
  you, the people you share the study with, and `wet_lab_admin`s can read it.
  `public` lets anyone, signed in or not, list the study and read its public
  record (title, alias, description, abstract, funding and accessions:
  `qiita study list --public` and `qiita study get --study-export-id` need no
  login), and lets every signed-in Qiita user read the study and its biosamples'
  data, including the values of any metadata fields you create for the study
  without a tier of their own.

`qiita study create --help` lists every option.

`qiita study patch` changes any of these values except `--default-tier`: name the
study and give only the values to change. `qiita study get` shows the study as it
stands:

```bash
qiita study patch --study-export-id "$STUDY_EXPORT_ID" --notes "Stool tubes moved to freezer C, rack 1."
qiita study get --study-export-id "$STUDY_EXPORT_ID"
```

The study is yours: you can do everything below on it without anyone granting you
access. To let someone else in, they log in to Qiita once, then:

```bash
qiita study access grant --study-export-id "$STUDY_EXPORT_ID" --email colleague@example.org --tier member
qiita study access list --study-export-id "$STUDY_EXPORT_ID"
```

`--tier` is `viewer`, `member`, or `admin`; creating biosamples, prep_samples or
sequenced_samples in the study needs `admin`. `qiita study access set-tier` and `revoke` take
the `--principal-idx` that `list` shows. Who can change which rows is in
[`auth.md`](../auth.md) under *Study access*.

As the study's owner, say whether traditional knowledge associated with its
genetic resources was used (CBD Decision 16/2, paragraph 10(c)). Only you, the
owner, can answer it, and you can change the answer later. What Qiita does with
the answer is in [`auth.md`](../auth.md) under *Traditional knowledge*:

```bash
qiita study traditional-knowledge set --study-export-id "$STUDY_EXPORT_ID" --answer not_used
```

`--answer` is `used` or `not_used`.

## 3. Create the biosamples

A biosample record represents the physical sample itself, independent of any sequencing.
`qiita biosample bulk-create` creates one biosample per row of a TSV file, all in one
request. It is the usual way in; [Appendix C](#appendix-c-adding-one-biosample-at-a-time)
covers adding a single biosample.

Putting biosamples into a study you do not own needs `admin` access on it, granted with
`qiita study access grant` by one of the study's admins or by a `wet_lab_admin`.

### The file

A tab-separated file with a header row and one biosample per row. Each column is one
of three kinds.

**The owner's biosample name.** One column, under any header you choose (such as
`sample_id`), holds your own name for each biosample, the name that matches your own
records. Every row needs one. It is stored under a field of that name, created on this
study the first time it is used; the report below names it then. It does not travel
with the biosample: someone reading the biosample on its own sees only the shared
metadata, but anyone with `member` access or above on *this study* sees it, so keep any
personally identifying information out of it.

**Attributes.** A column headed with one of the reserved names `biosample_accession`,
`ena_sample_accession`, `matrix_tube_id` or `metadata_checklist_name` sets that value
on the biosample itself. `biosample_accession` and `matrix_tube_id` are identifiers
that a preflight row can name a biosample by (step 4 lists all of those);
`ena_sample_accession` holds the biosample's ENA sample accession, and
`metadata_checklist_name` names the ENA checklist the biosample follows.
`biosample_accession` comes from registering with NCBI BioSample, so follow the same
rule as for a study's accessions: do not invent one.

**Metadata.** Every other column is metadata: its header names a field, and each cell
is that biosample's value for it.

A blank cell records nothing for that biosample. To record *why* a value is missing,
write a missing-value reason such as `not applicable`, `not collected` or `not provided`
in the cell instead; `qiita missing-value-reason list` prints them all. Spaces around a
header or a cell are ignored.

### How a metadata column finds its field

Each metadata header is matched, exactly and with case, against:

1. a global Qiita field, one shared by every study (`qiita biosample list-global-fields`
   lists them). By default a header matches a global field's display name, such as
   `qiita sample type`; with `--global-internal-names` it matches the field's internal
   name instead, such as `qiita_sample_type`.
2. a field already created on this study, by its display name.
3. otherwise, nothing: the column becomes a new `text` field on this study, named for
   its header, when you approve the import. A new field takes the study's default
   tier, so on a public study its values are public. For a field of any other data
   type, create it yourself first
   ([Appendix B](#appendix-b-creating-a-study-field-yourself)).

A column blank in every row is skipped, and no field is created for it. Each value is
parsed into its field's data type when the biosamples are created.

A global field's values on a study are written through a field named for the global
field's display name, and a study field of that name may exist that is not linked to the
global field. Once one does, a column named for the global field itself (by its display
name without `--global-internal-names`, or by its internal name with it) is refused on
that study, in bulk or one at a time; a column named for a study field linked to the
global field ([Appendix B](#appendix-b-creating-a-study-field-yourself)) still fills it.
`bulk-create` is built to catch mistakes like this before anything is created, so it
refuses, without a report, a file that would create such a field: with
`--global-internal-names`, a new column whose header is a global field's display name;
and, under either setting, an owner's biosample name field that would be created with a
global field's display name. A user who means to create such a field can do it one at a
time, with `create-field` ([Appendix B](#appendix-b-creating-a-study-field-yourself)) or
`qiita biosample create` ([Appendix C](#appendix-c-adding-one-biosample-at-a-time)).

The global fields `host taxon id` and `qiita sample type` need care. `host taxon id`
names the host, and is left out when the biosample has no host (such as for an
environmental biosample). It takes an NCBI taxonomy id — the number, not the name —
matched against the NCBI Taxonomy your site has loaded. How much that covers is a
per-site choice: a deploy starts with a small seeded set (`9606` human, `10090` mouse, a
few metagenome taxa), and an operator can load a full NCBI release, after which the
whole taxonomy is accepted. An id your site does not have is refused, and only your
operator can add one. On a site with only the seeded set, `qiita biosample list-terms
--field host_taxon_id` lists its ids; on a site that has loaded a full NCBI release, the
command refuses with `too_many_terms`. `qiita sample type` takes one of a fixed list of
terms, such as `feces`, `plasma`, `sea_water` or `control_blank`; `qiita biosample
list-terms` prints every one. A blank or other control is marked by a `control_*` term
in it, which makes the biosample a control whatever its `host taxon id`.

Extraction blanks and KatharoSeq positive controls need no biosample from this step
if you prepare the preflight with `qiita run-preflight presubmit` in step 4, because
the command creates one for each such control that has none. Every row of the
standard sample type still needs a biosample: one created here, or an existing one
linked to this study (step 4).


### The report and the approval code

The first run of `bulk-create` on a file creates nothing, unless its report would be
empty (only the owner's names, under a field the study already has, and fully filled
attribute columns). It prints a report to stderr of how each column would be used — the
columns that would fill a global field or an existing study field, with each field's
data type; those that would become new `text` fields, with up to 5 field names that they
resemble, to catch a misspelled header; the owner's biosample name field, when the run
would create it, with up to 5 field names that it resembles; the columns with blank cells;
and the columns blank in every row, which are skipped — and exits with status 1. The
report's first lines carry an approval code.

If every column is used as you intend, run the same command again with
`--approval-code` and that code: the biosamples and any new fields are then created
together. If not, change the file and run the command again without the code, for a new
report. If a change to the file or to the study's fields changes the report, the old
code no longer matches; the run then creates nothing and prints a new report with a new
code.

### Example 1: a tube id, a sample type and a host

Three stool samples and one extraction blank, each with a matrix tube id:

```text
sample_id	qiita_sample_type	host_taxon_id	matrix_tube_id
NICU01-D07	feces	9606	0362915847
NICU01-D14	feces	9606	0362915848
NICU02-D07	feces	9606	0362915851
BLANK-01	control_blank		0362915860
```

The `qiita_sample_type` and `host_taxon_id` headers are global fields' internal names,
so the run passes `--global-internal-names`:

```bash
qiita biosample bulk-create \
    --study-export-id "$STUDY_EXPORT_ID" \
    --tsv-file biosamples.tsv \
    --owner-biosample-id-field-name sample_id \
    --global-internal-names \
    --output created.tsv
```

```text
Nothing was created. The report below shows how each column of the file would be used.
If every column is used as you intend, approve it by rerunning this command with --approval-code 5c1e8a2f09b7.
If not, change the file (for example, rename a column to a global field's name), then rerun without --approval-code for a new report.

Columns that would fill a global field:
  - qiita_sample_type: global field 'qiita sample type' (internal_name 'qiita_sample_type'), matched on internal_name; data type terminology
  - host_taxon_id: global field 'host taxon id' (internal_name 'host_taxon_id'), matched on internal_name; data type terminology
The owner's biosample name field that would be created (unique, text):
  - sample_id
Columns with blank cells (a blank cell records nothing for that biosample; to record why a value is missing, write a missing-value reason such as 'not collected' or 'not provided' in the cell):
  - host_taxon_id: 1 of 4 cells blank
```

`matrix_tube_id` is an attribute column with every cell filled, so the report has
nothing to say about it. This is the study's first import under `sample_id`, so the
report names the field that would hold the owner's names. The extraction blank has no
host, so its blank `host_taxon_id` cell is intended. Without `--global-internal-names`,
both headers would have been listed as new text fields resembling the global fields — a
sign to add the flag. Every column is used as intended, so approve:

```bash
qiita biosample bulk-create \
    --study-export-id "$STUDY_EXPORT_ID" \
    --tsv-file biosamples.tsv \
    --owner-biosample-id-field-name sample_id \
    --global-internal-names \
    --output created.tsv \
    --approval-code 5c1e8a2f09b7
```

The command writes a TSV of the biosamples it created, in the file's row order, to the
file that `--output` names. That file must not already exist, and it is written only
when the biosamples are created:

```text
sample_id	biosample_idx	export_entity_id
NICU01-D07	1041	QB517
NICU01-D14	1042	QB518
NICU02-D07	1043	QB519
BLANK-01	1044	QB520
```

### Example 2: a collection date and your own columns

```text
sample_code	qiita_sample_type	host_taxon_id	biosample_accession	Collection Date	sampling_timepoint	notes	sample_position
GUT-0101	feces	9606	SAMN00000001	2026-03-02	day 7		A1
GUT-0102	feces	9606		2026-03-09	day 14	tube underfilled	A2
GUT-0103	feces	9606		2026-03-16	day 21		A3
GUT-0104	feces	9606	SAMN00000002	2026-03		collection day not recorded	A4
BLANK-0101	control_blank			not applicable	not applicable	extraction blank	H12
```

Run it the same way, with `--owner-biosample-id-field-name sample_code` and
`--global-internal-names`. The report:

```text
Nothing was created. The report below shows how each column of the file would be used.
If every column is used as you intend, approve it by rerunning this command with --approval-code 9d40b7e1c2a6.
If not, change the file (for example, rename a column to a global field's name), then rerun without --approval-code for a new report.

Columns that would fill a global field:
  - qiita_sample_type: global field 'qiita sample type' (internal_name 'qiita_sample_type'), matched on internal_name; data type terminology
  - host_taxon_id: global field 'host taxon id' (internal_name 'host_taxon_id'), matched on internal_name; data type terminology
Columns that would become new study-local text fields:
  - Collection Date (resembles 'collection date' [global display_name], 'collection_date' [global internal_name])
  - sampling_timepoint
  - notes
  - sample_position
The owner's biosample name field that would be created (unique, text):
  - sample_code
Columns with blank cells (a blank cell records nothing for that biosample; to record why a value is missing, write a missing-value reason such as 'not collected' or 'not provided' in the cell):
  - host_taxon_id: 1 of 5 cells blank
  - sampling_timepoint: 1 of 5 cells blank
  - notes: 2 of 5 cells blank
Attribute columns with blank cells (the attribute stays unset and can be set later with `qiita biosample patch`):
  - biosample_accession: 3 of 5 cells blank
```

`Collection Date` names no field, but resembles the global `collection date` field.
Approving now would put the dates in a new field of this study, where nothing outside
it would find them. Rename the header to the global field's name — `collection_date`,
since this run uses internal names — and run the command again without the code:

```text
Columns that would fill a global field:
  - qiita_sample_type: global field 'qiita sample type' (internal_name 'qiita_sample_type'), matched on internal_name; data type terminology
  - host_taxon_id: global field 'host taxon id' (internal_name 'host_taxon_id'), matched on internal_name; data type terminology
  - collection_date: global field 'collection date' (internal_name 'collection_date'), matched on internal_name; data type text
Columns that would become new study-local text fields:
  - sampling_timepoint
  - notes
  - sample_position
The owner's biosample name field that would be created (unique, text):
  - sample_code
```

(followed by the same blank-cell sections). The report has a new code; rerun with it to
create the five biosamples, the three new fields, and the `sample_code` field that holds
their owner's names. If your file must keep its own header, link the column to the
global field instead, as [Appendix B](#appendix-b-creating-a-study-field-yourself)
shows, and then run the file unchanged.

### Limits, and what all-or-nothing means

The request is all-or-nothing: if any row is refused, nothing is created, new fields
included, and the error names the row, counting the first row after the header as 0. A
file is limited to 2,000 rows, 50,000 metadata values and 2,000 columns besides the
owner's biosample name. The request that the command sends for a file is limited to 4
MiB; each value is sent with its column name, so long column names or values reach
this limit before the value limit, and the command says so when the server refuses a
file as too large. A file over the row, value or request-size limit can be split by
rows into several files, with the command run once for each, as long as each row's own
request fits in 4 MiB (quotes, backslashes and characters below U+0020 in a value are
sent escaped, as two to six characters each). A file over the column limit cannot be
split that way, since each file would create the same biosamples again. For a row too
large on its own or a file over the column limit, ask your operator, as raising either
limit needs a change to Qiita itself.

`--owner-biosample-id-field-name` cannot be, in any letter case, one of the output
column names (`biosample_idx`, `export_entity_id`) or one of the reserved names; nor,
for a field the run would create, a global field's display name. A study field with the
same name as a reserved name cannot be filled from a file, since that column sets the
attribute. Each of these can be done one biosample at a time
([Appendix C](#appendix-c-adding-one-biosample-at-a-time)).

The examples name the study by the `STUDY_EXPORT_ID` kept in step 2; `--study-idx` and
the `STUDY_IDX` work in their place.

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
against Qiita, links or creates the biosamples for its extraction blanks and
KatharoSeq positive controls, and
writes the identifiers it finds or creates into a copy of the file, which is the
copy you submit (see "Prepare the preflight for submission" below, which also
says when the command cannot be used).

### What Qiita takes from it

| From the preflight file | Has to match |
|---|---|
| each row's `biosample_accession`, `biosample_export_entity_id` and `matrix_tube_id` | a biosample you created in step 3, or one that `qiita run-preflight presubmit` created for a control |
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
presubmit` (below) makes the links a control needs to its plate's projects; you make every other link by hand:

```bash
qiita biosample link --study-export-id "$OTHER_STUDY_EXPORT_ID" --biosample-idx "$BIOSAMPLE_IDX"
```

`BIOSAMPLE_IDX` is the control's `biosample_idx`, from the file that step 3's
`--output` wrote. `OTHER_STUDY_EXPORT_ID` is the other study's `export_entity_id`, kept
from its `qiita study create` output as in step 2; `--study-idx` takes its `study_idx`
instead. A link that already exists is reported and left as it is.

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

The command does not set any biosample identifiers. You do not need to set them
yourself: running `qiita run-preflight presubmit` with `--check-legacy-sample-name`
on the file fills them in for you, as long as the biosamples for its standard rows
have been added to the Qiita database first (step 3), and each row's study has a
field named `sample_name` whose values are unique within the study (see "Prepare the
preflight for submission" below).

### Prepare the preflight for submission

Once the preflight file has its identifiers set, a `wet_lab_admin` (or above) can
have Qiita check the file and fill in its controls, as shown below.
Note that for a file built from a legacy run with `qiita run-preflight
convert-legacy`, only the project identifiers are set, so add
`--check-legacy-sample-name` to the command below; it fills in the rows'
biosample identifiers, as described further down this section.

```bash
qiita run-preflight presubmit ./preflight.db --output ./preflight-with-export-ids.db
```

The command sends the file to Qiita, which, in one all-or-nothing step:

- links each control whose identifiers name an existing, unretired
  biosample to the studies of all the projects on its plate, where that link is
  missing;
- creates a biosample for each extraction blank or KatharoSeq positive control that
  has no identifier, or only a `matrix_tube_id` that no biosample has, linked to those
  studies and marked as that control, with the tube id if it had one. A KatharoSeq
  control's cell count and rack id stay in the preflight file, which Qiita keeps
  with the pool;
- checks that each row of the standard sample type names an existing biosample, and
  changes nothing in Qiita for it.

The command writes the file back, with the `biosample_export_entity_id` of each
biosample it created, found by sample name, or found from an earlier run on the
same file filled in, to the path `--output` names, and prints that path and any
warnings as JSON:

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

A warning names a row marked `do_not_use`, which is skipped; a control whose
biosample is retired, which presubmit does not link, and whose sequenced sample
will be refused until a system_admin un-retires the biosample; or a study whose
link to a control's biosample is retired, which presubmit leaves retired. None
of these stops the command. `--output` must name a new file; the command does
not overwrite anything, including the file you sent.

If anything cannot be resolved — a project or biosample identifier that names
nothing, two controls to be created that share a `matrix_tube_id` — the command
lists every problem and Qiita changes nothing.

A preflight built from a legacy samplesheet usually has no biosample identifier on
its rows. With `--check-legacy-sample-name`, the command finds each such row's
biosample by its sample name, in a field named `sample_name` that is unique within
its project's study. It then writes that biosample's `biosample_export_entity_id`
into the output, so the file needs no hand-editing before you submit it. This
lookup is for preflights built from legacy samplesheets, and will be retired once
preflights are built natively.

If you need to run the command again before submitting, you can run it on the
file it wrote or on the original, unchanged: a blank with no identifier gets the
biosample that the first run created for it, not a second one. Do not edit or
rebuild the original and run the command on that, because each blank with no
identifier in a changed file gets a new biosample. If the command answers that
another presubmit of the file created one of its controls first, nothing was
written; run it again. Submit the file from the last run. Do not run the command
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
no flags for them. A system_admin carrying a prep over from legacy Qiita adds
`--sequenced-pool-idx <legacy prep id>` to create the pool at that id (below
25,000). One command creates the run, the pool and one prep_sample per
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
covers the flags Illumina does not have and which protocol to choose.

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
qiita ticket summary          # counts by state, what is running, what needs your attention
qiita ticket list --active
qiita ticket status <idx>
qiita ticket steps <idx>      # each step attempt, with the failure kind and reason of a failed one
qiita ticket logs <idx> --step-index 0
qiita ticket run <idx>        # re-drive a failed job, resuming at the first unfinished step
qiita ticket redrive --sequenced-pool-idx <pool>   # list your failed jobs in the pool; --execute re-drives each
qiita ticket dismiss <idx>    # take a job off "needs your attention" once you have handled it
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

## 7. Share loaded prep_samples with another study

Prep_samples already loaded under one study can be shared with a group through a study
of their own, without loading them again. The group reads the prep_samples linked to
their study, and what is processed from them, and no other prep_sample of the first
study.

Access follows each prep_sample's study links: anyone who can read one of the studies a
prep_sample is linked to can read it and everything processed from it, such as its
assemblies' LCGs and MAGs. A prep_sample linked to a public study is readable by every
signed-in user, whatever other studies it is in. A biosample's link to a study does not
open its prep_samples.

Linking a prep_sample needs `admin` on the study it goes into and on every study it is
already in. Linking its biosample needs `admin` on the study it goes into and owning the
biosample. A `wet_lab_admin` needs none of these, so a `wet_lab_admin` usually does the
linking.

```bash
# The group's study, and its people (each logs in to Qiita once first)
GROUP=$(qiita study create --title "Group A prep_samples from the 2026 pool")
GROUP_IDX=$(jq -r .study_idx <<<"$GROUP")
qiita study access grant --study-idx "$GROUP_IDX" --email lead@example.org --tier admin

# The group's biosamples first: a prep_sample is linked only to a study its biosample is in.
# A TSV with an export_entity_id column of QB… ids (or --key for another identifier).
qiita biosample bulk-link --study-idx "$GROUP_IDX" --tsv-file group-a-biosamples.tsv

# Then their prep_samples: every prep_sample on the pool whose biosample is now in the
# study, with the others listed under not_in_study. Nothing is linked if the pool holds
# a non-retired prep_sample you may not link, or one whose biosample is in the study
# and whose link to the study is retired ...
qiita prep-sample bulk-link --study-idx "$GROUP_IDX" --sequenced-pool-idx <pool>
# ... or a TSV with a prep_sample_idx column, all or nothing
qiita prep-sample bulk-link --study-idx "$GROUP_IDX" --tsv-file group-a-prep-samples.tsv
```

The group then downloads what they read, for example an assembly run's genomes:

```bash
qiita assembly export --processing-idx <assembly processing> --study-idx "$GROUP_IDX" \
    --output-dir group-a-genomes --data-plane-url grpc+tls://<host>:443
```

Masked reads are not shared this way: their export is `system_admin` only. Submitting
new work on a shared prep_sample still needs `admin` on every study it is in.

## Not covered here

- **What happens to the reads next** — read masking (host-filtering among it),
  alignment and feature tables: `qiita submit-host-filter-pool`, `submit-block-mask-pool`,
  `submit-align-pool`, `feature-table build`.
- **Loading reference databases** — reserved for `wet_lab_admin` and above;
  everybody else uses the references already loaded.

## Appendix A: Working on a remote machine

Log in once where you do have a browser, then carry the token across:

```bash
# On your laptop, once:
qiita login && cat ~/.qiita/token

# On the remote machine:
export QIITA_CONTROL_PLANE_URL=https://qiita-miint.ucsd.edu/
export QIITA_TOKEN='<paste the token string>'
qiita whoami          # no login needed here
```

If you have not accepted the terms of use yet (`whoami` shows
`"terms_acceptance": "not_accepted"`), run `qiita terms accept` on either machine.

The token is what identifies you, whatever Unix account you are using — so
`sudo -u qiita env QIITA_TOKEN=… qiita …` still acts as you.

## Appendix B: Creating a study field yourself

`bulk-create` creates a `text` field for a column that names no field. Create one
yourself, before running the file, when a column needs another data type, or when it
should fill a global field without renaming its header.

A field of another data type:

```bash
qiita biosample create-field \
    --study-export-id "$STUDY_EXPORT_ID" \
    --display-name "collection depth m" \
    --data-type numeric
```

`--data-type` is one of `text`, `numeric`, `boolean`, `date` or `terminology`. The
display name is the header the file then uses for the field.

A field linked to a global field, so that a column keeps its own header and still fills
the global field — `Collection Date` in step 3's second example:

```bash
qiita biosample create-field \
    --study-export-id "$STUDY_EXPORT_ID" \
    --display-name "Collection Date" \
    --biosample-global-field-internal-name collection_date
```

A linked field takes its data type from the global field, so it takes no `--data-type`.
In a `bulk-create` report, a column that names a linked field is listed among the
columns that would fill an existing study field, with the internal name of the global
field that it fills.
`qiita biosample list-global-fields` lists the global fields and their internal names.

## Appendix C: Adding one biosample at a time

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
    --study-export-id "$STUDY_EXPORT_ID" \
    --owner-biosample-id-field-name sample_id \
    --owner-biosample-id-value SAMPLE-1 \
    --biosample-accession SAMN0000001 \
    --metadata "host taxon id=9606" | jq -r .biosample_idx)
```

Unlike `bulk-create`, it creates no field for a metadata name: one that matches no
field is refused.
