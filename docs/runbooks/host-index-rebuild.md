# Rebuilding a host index without contaminated contigs

For a system_admin, working from the deploy host.

How to take contigs that are not host out of a host-filter index: find them, flag
them, build a new host reference without them, point the host-filter profile at it,
and re-mask. The first use was Epstein–Barr virus (EBV) in
`HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0: `chrEBV` from GRCh38 and
`HG02738#2#JBJXQK010000057.1` from the HG02738 maternal haplotype. With them in the
index, EBV reads were masked as human.

Nothing here edits a built index or an existing mask. The new reference is a second
reference beside the old one, and its features are the old one's own (no FASTA is
read, nothing is re-hashed). The old reference stays active, because the masks
already minted against it keep naming it. The rebuild runs on the cluster as a
`host-reference-derive` work ticket. Its builders and their sizing are
`host-reference-add`'s, so a source that `host-reference-add` could index can be
re-derived with the same resources.

## What you need

- A PAT for a system_admin carrying `reference:read`, `reference:write`,
  `reference:exclusion:write`, `mask_definition:lifecycle` (the repoint and the
  mask deprecation) and `prep_sample:write` (the re-mask and any re-alignment);
  `docs/auth.md` lists which command needs which.
- Shell access on the deploy host for `make lake-shell` (steps 2 and 6).
- The EBV reference genome, NC_007605.1, as a FASTA file on that host.

Below, `S` is the reference being cleaned, `D` the one derived from it, and `P` the
host-filter profile.

## 1. Find the reference and the profile

```bash
qiita host-filter-profile list --platform illumina
qiita reference list --host --active
```

The profile list names each profile's host by `host_term_idx`; the human one is
the row whose term is NCBI taxon 9606:

```sql
-- make lake-shell
SELECT p.idx AS profile_idx, t.term_id, t.label, p.rype_reference_idx, p.minimap2_reference_idx
FROM qiita_cp.qiita.host_filter_profile p
JOIN qiita_cp.qiita.terminology_term t ON t.idx = p.host_term_idx
WHERE p.platform = 'illumina';
```

That profile's `rype_reference_idx` is `S`. Note its
`minimap2_reference_idx` too: the second stage is a separate reference (step 3).

## 2. Screen the reference for every contig that is not host

Do not stop at the contigs already reported. Many HPRC assemblies come from
EBV-transformed cell lines, so expect more EBV contigs than the two found first.
Align `S`'s own sequence, as stored in the lake, against the EBV genome with miint,
and list each contig that hits, with its length beside the length of EBV it covers.
The hits go into a table, so the report can be re-run (or re-cut) without realigning:

```sql
-- make lake-shell; raise the limits first, this is one pass over all of S.
SET threads = 16; SET memory_limit = '64GB';

CREATE TABLE ebv AS
    SELECT read_id, sequence1 FROM read_fastx('/path/to/NC_007605.1.fasta');

-- The contigs' chunks as queries, named by feature_idx. A contig's chunks share
-- its name; a hit only needs to say which contig it is in.
CREATE VIEW source_chunk AS
    SELECT c.feature_idx AS read_id, c.chunk_data AS sequence1
    FROM qiita_lake.reference_sequence_chunks c
    SEMI JOIN qiita_cp.qiita.reference_membership m
        ON m.feature_idx = c.feature_idx AND m.reference_idx = <S>;

CREATE TABLE ebv_hit AS
    SELECT read_id AS feature_idx, position, stop_position
    FROM align_minimap2('source_chunk', subject_table := 'ebv', preset := 'asm20');

WITH contig_length AS (
    SELECT c.feature_idx, sum(length(c.chunk_data)) AS contig_bp
    FROM qiita_lake.reference_sequence_chunks c
    SEMI JOIN ebv_hit h ON h.feature_idx = c.feature_idx
    GROUP BY c.feature_idx
)
SELECT m.accession, h.feature_idx, l.contig_bp,
       sum(h.stop_position - h.position) AS ebv_aligned_bp
FROM ebv_hit h
JOIN contig_length l USING (feature_idx)
JOIN qiita_cp.qiita.reference_membership m
    ON m.feature_idx = h.feature_idx AND m.reference_idx = <S>
GROUP BY ALL
ORDER BY ebv_aligned_bp DESC;
```

**A flag removes a whole contig.** Flag a contig that *is* EBV: its length is
about the EBV genome's (~172 kb), and most of it aligns. A long human contig with a
short EBV-like stretch is a human contig, and flagging it would drop human sequence
from the filter. Leave it, and raise it with whoever curates the source assemblies.

If the original FASTAs are at hand (on the HPC that built the source), the same
screen with stand-alone minimap2 against them is equivalent: the flags take the
FASTA-header accessions.

## 3. Check the second stage

If the profile has a `minimap2_reference_idx`, run the screen in step 2 against that
reference too. If it is clean, keep it: step 7 leaves the second stage as it is
unless told otherwise. If it is not, clean it the same way (steps 4–6 against it)
and pass its derived reference to step 7 with `--minimap2-reference-idx`.

## 4. Flag the contigs

```bash
qiita-admin reference host-contig-flag add --reference-idx <S> \
    --accession 'chrEBV' --accession 'HG02738#2#JBJXQK010000057.1' \
    --reason "Epstein-Barr virus genome; masks EBV reads as human"
qiita reference host-contig-flag list --reference-idx <S>
```

Quote each accession: a pangenome accession contains `#`, which an unquoted shell
argument would turn into a comment. For many contigs, use `--accession-file` (one
per line; lines starting with `#` are comments).

The flag is all-or-nothing: if one accession does not resolve, nothing is flagged
and the `422` names every one that did not. An accession can be missing because
its contig was byte-identical to another and was stored once under the
alphabetically first name. Flag it by the `feature_idx` from step 2 instead
(`--feature-idx`).

Flags change nothing on their own. The built index and every mask stay as they are.

## 5. Derive the clean reference

```bash
qiita reference derive-host --source-reference-idx <S> \
    --name HPRCr2-hg38-T2TCHM13v2.0-gencode49 --version 1.1
```

This creates `D` and snapshots the flags it excludes. It then submits the
`host-reference-derive` ticket and watches it to `active` (`--no-watch` to return
at once). By default it rebuilds each index type `S` has, with `S`'s own `w` and
preset; `--no-rype-index` / `--no-minimap2-index`, `--rype-w` and
`--minimap2-preset` override that.

The job writes the kept contigs' sequence chunks to its workspace before the
builders read them, so the scratch it needs is about the size of `S`'s chunks.

The snapshot is fixed: flagging or unflagging on `S` afterwards does not change `D`.
To exclude more contigs later, flag them on `S` and derive again (`--version 1.2`).

## 6. Verify the derived reference

```bash
qiita reference derivation --reference-idx <D>    # source S, and the flags excluded
qiita reference list --host --active              # D is active
```

In `make lake-shell`, check that `D` has `S`'s members less the flagged ones, and
that the EBV genome no longer classifies as host. Tile EBV into 150 bp reads and
classify them against each reference's rype index, at the host filter's threshold
(`_RYPE_THRESHOLD` in `jobs/host_filter.py`; substitute its current value for
`<_RYPE_THRESHOLD>`):

```sql
SELECT reference_idx, count(*) AS member
FROM qiita_cp.qiita.reference_membership
WHERE reference_idx IN (<S>, <D>)
GROUP BY ALL;

SELECT reference_idx, fs_path
FROM qiita_cp.qiita.reference_index
WHERE reference_idx IN (<S>, <D>) AND index_type = 'rype' AND shard_id IS NULL;

CREATE TABLE ebv_tile AS
    SELECT row_number() OVER () AS read_id, substr(e.sequence1, t.start, 150) AS sequence1
    FROM ebv e, range(1, length(e.sequence1) - 149, 75) t(start);

SELECT count(DISTINCT read_id) AS host_tile
FROM rype_classify('<fs_path of S or D>', 'ebv_tile', id_column := 'read_id', threshold := <_RYPE_THRESHOLD>);
```

Expect many host tiles against `S` and none, or a few borderline ones, against `D`.
Run the same tiling over a human sequence that was kept (a stretch of any kept
contig) as a control: it must be host against both.

## 7. Point the profile at the derived reference

```bash
qiita-admin host-filter-profile repoint --profile-idx <P> --rype-reference-idx <D> \
    --reason "EBV contigs removed: chrEBV, HG02738#2#JBJXQK010000057.1"
qiita host-filter-profile history --profile-idx <P>
```

Without a minimap2 option the second stage stays as it is (`--minimap2-reference-idx
N` replaces it, `--no-minimap2` drops it). The repoint refuses a reference that is
not a host reference, not active, or lacks that stage's index, and records who
changed what and why. To roll back, repoint to `S`; the history records that too.

From now on every submission for that host and platform resolves to `D`, so its
masks are new ones. Masks already minted keep naming `S`.

## 8. Re-mask the affected pools

Re-submit each pool whose prep_samples were masked against `S`:

```bash
qiita submit-block-mask-pool --sequencing-run-idx <R> --sequenced-pool-idx <pool>
```

Do not pass `--force` or `--host-*-reference-idx`: without them each prep_sample
resolves through the profile, which now names `D`. The new mask sits beside the
old one. Anything built on the old mask (alignments, feature tables) is rebuilt
from the new one the same way it was first built, e.g.
`qiita submit-align-pool --mask-idx <new mask>`.

## 9. Deprecate the old masks, after their replacements exist

Once a pool's new mask is complete, deprecate the mask it replaces and name the
replacement:

```bash
curl -sS -X PATCH "$QIITA_CONTROL_PLANE_URL/api/v1/mask-definition/<old mask>/status" \
    -H "Authorization: Bearer $QIITA_TOKEN" -H 'Content-Type: application/json' \
    -d '{"status": "deprecated", "superseded_by": <new mask>,
         "reason": "host index contained EBV contigs; re-masked against reference <D>"}'
```

Do not deprecate first. The old mask would have no replacement to name, and nothing
could be minted against it while the replacement does not yet exist. The route refuses
while a work ticket carrying the old mask is unfinished, or while the mask is a
side of a `same` or `similar` output equivalence.

## 10. Keep the old reference

Leave `S` active: the masks minted against it keep naming it. `D`'s derivation and
the profile's history both name `S` too, so a `DELETE /reference/<S>` is refused
anyway (`409`, before anything is removed).
