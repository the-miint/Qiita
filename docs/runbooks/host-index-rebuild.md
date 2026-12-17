# Rebuilding a host index without contaminated contigs

For a system_admin, working from the deploy host.

How to take sequence known not to be host out of a host-filter index: flag the
contigs that carry it, build a new host reference that leaves each flagged contig out
or masks its contaminated stretch with Ns, point the host-filter profile at it, and
give each mask minted against the old reference a successor on the new one. The
first use was Epstein–Barr virus (EBV) in `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0:
`GRCh38#0#chrEBV` from GRCh38, which is the EBV genome and is left out, and
`HG02738#2#JBJXQK010000057.1` from the HG02738 maternal haplotype, a 1.17 Mb host
contig whose first 26 kb are EBV, which are masked. With them in the index, EBV reads
were masked as human.

Nothing here edits a built index or an existing mask. The new reference is a second
reference beside the old one. The contigs it keeps are the old one's own features (no
FASTA is loaded, nothing is re-hashed); a masked contig is new sequence, stored as a
feature of its own, and the old one's copy is untouched. The old reference stays
active, because the masks already minted against it keep naming it. The rebuild runs
on the cluster as a `host-reference-derive` work ticket. Its builders and their
sizing are `host-reference-add`'s, so a source that `host-reference-add` could index
can be re-derived with the same resources.

## What you need

- The contigs to flag, from a screen of the source assemblies against the
  contaminant done beforehand (see "Before you start"), and, for each contig to
  mask, the contaminated stretch as a BED interval.
- The FASTA files `S` was loaded from (or any FASTA holding the same contig
  sequences, on either strand), on the deploy host: a flag names a contig by its
  sequence.
- A PAT for a system_admin carrying `reference:read`, `reference:write`,
  `reference:exclusion:write` and `mask_definition:lifecycle` (the repoint, the
  successor masks and their output equivalences), plus `prep_sample:write` if step 7
  sends you to re-mask; `docs/auth.md` lists which command needs which.
- The data check: whether any stored read masked against the old reference is
  affected by the flagged contigs. Step 7 cites it, and its result decides that step.
- Shell access on the deploy host for `make lake-shell` (steps 1, 4 and 6).
- The contaminant's genome as a FASTA file on that host, for the check in step 4
  (for EBV, NC_007605.1).

Below, `S` is the reference being cleaned, `D` the one derived from it, and `P` the
host-filter profile.

## Before you start: the contigs to flag

This runbook starts from a list of contigs already known not to be host. For the EBV
clean-up, every HPRC contig was screened against EBV, which found the two above.

**Leave out a contig that *is* the contaminant; mask one that carries it.** A contig
whose length is about the contaminant genome's (EBV's is ~172 kb), and that aligns
along most of it, is the contaminant: flag it whole. A long host contig with a
contaminant stretch is host sequence: flag it with the stretch as a mask interval, so
the derived reference keeps the rest of the contig with the stretch as Ns. Take the
interval from the screen's alignment, on the contig's own coordinates (the target
side of a PAF line), then check its edges by aligning short windows of the contig
(250 bp, say) to the contaminant: a whole-contig alignment can cover only part of a
repeat array, as it did for HG02738, whose EBV runs from its first base to about
25,828, past the alignment's 292–23,647. PAF and BED are both 0-based and
half-open, so a PAF target start and end go into the BED unchanged; from a 1-based
tool (SAM, BLAST), subtract one from the start. Raise a masked contig with whoever
curates the source assemblies as well.

The profile's second stage, its `minimap2_reference_idx`, needs the same care. It
is often the same reference as the first stage (`host-reference-add` builds both
indexes on one reference), and then step 5 moves both stages to the derived one. If
it is a different reference, the screen must have covered its contigs too; if any
of them are contaminated, clean it the same way (steps 2–4 against it) and pass its
derived reference to step 5.

## 1. Find the reference and the profile

```bash
qiita host-filter-profile list --platform illumina
qiita reference list --host --active
```

The profile list names each profile's host by `host_term_idx`; the human one is
the row whose term is NCBI taxon 9606:

```sql
-- make lake-shell
SELECT p.idx AS profile_idx, t.term_id, t.label,
       p.rype_reference_idx, r.name AS rype_name, r.version AS rype_version,
       p.minimap2_reference_idx, m.name AS minimap2_name, m.version AS minimap2_version
FROM qiita_cp.qiita.host_filter_profile p
JOIN qiita_cp.qiita.terminology_term t ON t.idx = p.host_term_idx
JOIN qiita_cp.qiita.reference r ON r.reference_idx = p.rype_reference_idx
LEFT JOIN qiita_cp.qiita.reference m ON m.reference_idx = p.minimap2_reference_idx
WHERE p.platform = 'illumina';
```

That profile's `rype_reference_idx` is `S`, and `rype_name`, `rype_version` are
`<S-name>`, `<S-version>` (steps 2 and 3). Note whether its `minimap2_reference_idx` is `S`
too (step 5).

## 2. Flag the contigs

Flag by sequence. The members of a reference loaded before accessions were stored
(as `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0 was) have none, so they cannot be
named by accession; and only a flag made by sequence can mask. Write the mask
intervals as a BED file, one line per interval (name, start, end; further columns
are ignored):

```bash
printf 'HG02738#2#JBJXQK010000057.1\t0\t25828\tEBV\n' > ebv-mask.bed
```

Then flag every contig in one call, naming each record of the FASTA to flag with
`--contig` (repeat it for each). The name is the record's header exactly as the FASTA
holds it, PanSN prefix included. `--all-records` flags every record of the file
instead, for a FASTA holding only the contigs to flag; the CLI refuses
`--sequence-file` with neither. A contig the BED names is masked; one it does not is
left out:

```bash
qiita-admin reference host-contig-flag add --reference-idx <S> \
    --sequence-file contaminated-contigs.fa \
    --contig 'GRCh38#0#chrEBV' --contig 'HG02738#2#JBJXQK010000057.1' \
    --mask-bed ebv-mask.bed \
    --reason "Epstein-Barr virus: GRCh38#0#chrEBV is the genome; HG02738 begins with 26 kb of it"
qiita reference host-contig-flag list --reference <S-name> <S-version>
```

`contaminated-contigs.fa` is any FASTA holding the two records, such as the two
source assembly FASTAs concatenated, or the two records extracted from them
(`samtools faidx`). Quote each name: a pangenome name contains `#`, which an
unquoted shell argument would turn into a comment. The CLI hashes each named record
the way a load does and sends the hashes, the length and the intervals; the BED's
coordinates are on the record as this FASTA holds it, and the derive places them on
whichever strand `S` stored. The list shows each flag's `contig_name` and its mask
intervals.

The flag is all-or-nothing: if one record matches no member of `S`, nothing is
flagged and the `422` names it. Check that the FASTA is the one `S` was loaded from:
a record edited since (a different assembly release, soft-masking changed to hard
N) is other sequence. A record the BED names past its end, or with overlapping
intervals, is refused by the route (`422`) and nothing is flagged. To change a
contig's mask, remove its flag by the `feature_idx` the list shows
(`host-contig-flag remove --feature-idx`) and flag it again.

For a reference whose members do carry accessions, `--accession` and
`--accession-file` still flag contigs to leave out, and `--feature-idx` names a
member directly.

Flags change nothing on their own. The built index and every mask stay as they are.

## 3. Derive the clean reference

```bash
qiita reference derive-host --source-reference <S-name> <S-version> \
    --name HPRCr2-hg38-T2TCHM13v2.0-gencode49 --version 1.1
```

This creates `D` and snapshots the flags it excludes. It then submits the
`host-reference-derive` ticket and watches it until it ends, exiting non-zero if it
does not complete (`--no-watch` to return at once). By default it rebuilds each index type `S` has, with `S`'s own `w` and
preset; `--no-rype-index` / `--no-minimap2-index`, `--rype-w` and
`--minimap2-preset` override that.

The job writes the kept contigs' sequence chunks to its workspace before the
builders read them, so the scratch it needs is about the size of `S`'s chunks. A
masked contig is held whole in memory while it is masked, a few MB for a pangenome
contig. The ticket fails before minting anything if a masked contig's stored
sequence matches neither strand of the one it was flagged from, or if masking would
change nothing (the interval is already N): the coordinates would land on other
sequence.

The snapshot is fixed: flagging or unflagging on `S` afterwards does not change `D`.
To exclude more contigs later, flag them on `S` and derive again (`--version 1.2`).

## 4. Verify the derived reference

```bash
qiita reference derivation --reference HPRCr2-hg38-T2TCHM13v2.0-gencode49 1.1    # source S, and the flags excluded
qiita reference list --host --active              # D is active
qiita-admin reference list --name HPRCr2-hg38-T2TCHM13v2.0-gencode49 --version 1.1   # D's reference_idx
```

The `qiita-admin` steps and the SQL below take `D`'s and `S`'s `reference_idx`, which
`qiita-admin reference list` prints.

In `make lake-shell`, check that `D` has `S`'s members less the ones left out (a
masked contig is replaced by its masked copy, so it does not change the count), and
that the EBV genome no longer classifies as host. Tile EBV into 150 bp reads and
classify them against each reference's rype index, at the host filter's threshold
(`_RYPE_THRESHOLD` in `jobs/host_filter.py`; substitute its current value for
`<_RYPE_THRESHOLD>`):

```sql
SELECT reference_idx, count(*) AS member
FROM qiita_cp.qiita.reference_membership
WHERE reference_idx IN (<S>, <D>)
GROUP BY ALL;

-- The build that host filtering uses: the newest one, which is the one a submission picks.
SELECT DISTINCT ON (reference_idx) reference_idx, fs_path
FROM qiita_cp.qiita.reference_index
WHERE reference_idx IN (<S>, <D>) AND index_type = 'rype' AND shard_id IS NULL
ORDER BY reference_idx, created_at DESC, reference_index_idx DESC;

CREATE TABLE ebv AS
    SELECT read_id, sequence1 FROM read_fastx('/path/to/NC_007605.1.fasta');

CREATE TABLE ebv_tile AS
    SELECT row_number() OVER () AS read_id, substr(e.sequence1, t.start, 150) AS sequence1
    FROM ebv e, range(1, length(e.sequence1) - 149, 75) t(start);

SELECT count(DISTINCT read_id) AS host_tile
FROM rype_classify('<fs_path of S or D>', 'ebv_tile', id_column := 'read_id', threshold := <_RYPE_THRESHOLD>);
```

Expect many host tiles against `S` and none, or a few borderline ones, against `D`.
Run the same tiling over human sequence that was kept as a control: a stretch of any
kept contig, and the unmasked part of each masked contig (for HG02738, from base
25828 on). It must be host against both.

## 5. Point the profile at the derived reference

```bash
qiita-admin host-filter-profile repoint --profile-idx <P> \
    --rype-reference-idx <D> --minimap2-reference-idx <D> \
    --reason "EBV removed: GRCh38#0#chrEBV left out, HG02738#2#JBJXQK010000057.1 masked"
qiita host-filter-profile history --profile-idx <P>
```

This is for a profile whose two stages both name `S` (step 1); `D` has both
indexes, because step 3 rebuilt each index type `S` has. Leaving out the minimap2
option keeps the second stage as it is, which here would leave it on `S`, EBV
contigs included. Where the second stage is a different, clean reference, leave the
option out; `--no-minimap2` drops the second stage. The repoint refuses a reference that is
not a host reference, not active, or lacks that stage's index, and records who
changed what and why. To roll back, repoint to `S`; the history records that too.

From now on every submission for that host and platform resolves to `D`. Masks
already minted keep naming `S`; step 6 gives each one its successor on `D`.

## 6. Mint each affected mask's successor

List the active masks that name `S` in either stage:

```sql
-- make lake-shell
SELECT mask_idx, filter_workflow, filter_version,
       CAST(params->>'host_rype_reference_idx' AS BIGINT) AS rype,
       CAST(params->>'host_minimap2_reference_idx' AS BIGINT) AS minimap2
FROM qiita_cp.qiita.mask_definition
WHERE status = 'active'
  AND <S> IN (CAST(params->>'host_rype_reference_idx' AS BIGINT),
              CAST(params->>'host_minimap2_reference_idx' AS BIGINT))
ORDER BY mask_idx;
```

A mask records its builds, not how it got them, so sort the list by its pair
(`rype`, `minimap2`):

- **The pair `P` pointed at before step 5** (step 1): minted through the profile.
  Its successor takes `P`'s current builds, so a later submission through `P` with
  the same config lands on it:

  ```bash
  qiita-admin host-filter-profile mask-successor --mask-idx <old mask> --profile-idx <P>
  ```

  The route refuses (`409`) a mask whose pair `P` was never repointed away from, or
  that another profile names now or did before (another platform's profile on the
  same builds): it cannot tell which profile minted it. Treat such a mask as the next
  kind. If that other profile still points at `S`, submissions through it keep
  landing on the old mask; repoint it too (step 5) if it should move.

- **Any other pair**, such as `S` with another second stage or none: minted with
  explicit host references (a submission's `--host-rype-reference` /
  `--host-minimap2-reference`), or attributed to no single profile above. Name
  its successor's references yourself: its own pair with `D` in place of `S`. A later
  submission naming those references lands on it:

  ```bash
  qiita-admin host-filter-profile mask-successor --mask-idx <old mask> \
      --rype-reference-idx <its rype, or D where it was S> \
      --minimap2-reference-idx <its minimap2, or D where it was S>
  # or, for a mask with no second stage:
  qiita-admin host-filter-profile mask-successor --mask-idx <old mask> \
      --rype-reference-idx <its rype, or D where it was S> --no-minimap2
  ```

  The route keeps you to that: each stage must keep the mask's build or take a
  reference derived from it, with the same stages present (`409` otherwise).

Either way the successor is the mask's own params with the new builds as the host
references, rebuilt by the code a submission mints with, and each build must be
active with its stage's index built, as for the repoint. The route also refuses a
mask on the legacy adapter hash: run `qiita-admin backfill mask-adapter-hash`, which
re-keys it, then retry. A mask whose params a submission no longer builds (minted
under earlier constants) gets no successor, and its prep_samples mint a new mask on
their next submission as before. Each refusal is a `409` naming the reason; the rest
of the list goes ahead. Nothing is re-masked: the successor has no runs of its own.

## 7. Record that the old and new masks are similar

This step is for the case where the data check found no stored read affected by the
flagged contigs. If it found some, the two masks do not give equivalent outputs:
re-mask those pools instead. For a mask of the profile kind, submit
`qiita submit-block-mask-pool` without `--force` or `--host-*-reference`, so each
prep_sample resolves through the profile and its run lands on the successor. For one
of the explicit kind, submit with `--force` and the successor's references.

For each pair from step 6:

```bash
qiita-admin output-equivalence open mask <old mask> <successor>
qiita-admin output-equivalence decide <output_equivalence_idx> --verdict similar \
    --reason "host index rebuilt without EBV (reference <D>); data check found no stored reads affected by them"
```

`open` prints the `output_equivalence_idx`. A `similar` verdict puts the two masks in
one group. The reads that resolve through a group ([`deciding-output-equivalence.md`,
section 4](deciding-output-equivalence.md#4-what-each-prep_sample-resolves-to)) then take each prep_sample from the run it already has under the old mask,
since the successor has none. The others read the mask they are given: to align the
existing reads, pass the old mask (`qiita submit-align-pool --mask-idx <old mask>`).
Do not re-submit these pools for masking afterwards: a block-mask submission that
resolves to the successor (through the profile, or naming its references) re-masks
every prep_sample under it, because its `only_missing` check reads gates under that
mask alone (#877).

Both masks stay active; do not deprecate the old one, because the verdict refuses a
deprecated side and a deprecation refuses a side of a `similar` verdict.

## 8. Keep the old reference

Leave `S` active: the old masks keep naming it. Those masks, `D`'s derivation and the
profile's history all name `S`, so a `DELETE /reference/<S>` is refused anyway (`409`,
even with `force`, before anything is removed).
