# Verifying a prep_sample's data type

For admins and operators. How to load the rRNA marker references and submit `verify-data-type`,
which samples up to 10,000 of a prep_sample's raw reads, classifies them with SortMeRNA and
writes one `data_type` QC check. Its `prep_sample_data_type_metric` row carries the share of
reads per class, and its verdict comes from the prep_sample's protocol (thresholds below, in
`qiita_compute_orchestrator.jobs.marker_gene_check`).

| Protocol | Verdict |
|---|---|
| any thresholded protocol, under 1,000 sampled reads | `info`, `insufficient_reads` |
| `short_read_amplicon`, `long_read_amplicon` | under 0.5 of sampled reads classified: `info`, `no_rrna_marker`; otherwise `fail`, `data_type_mismatch` when the top class holds under 0.90 of the classified reads |
| `short_read_metagenomics`, `long_read_metagenomics` | `fail`, `data_type_mismatch` at 0.05 or more of sampled reads classified |
| `short_read_transcriptomics` | `info` |

`no_rrna_marker` is the expected result for amplicons that are not rRNA. ITS sits in the rRNA
operon but between the genes, so it is none of the four classes; a read is classified only
when its best-scoring alignment across all four references covers at least 50% of the read.

## Reference databases

One reference per class, each loaded as a `sequence_reference`. Each file is read by SortMeRNA
through `read_fastx`, so gzipped FASTA is fine; the commands below write `T` for `U`. The two
SILVA releases differ because the 144 export (August 2026) has no LSU files; 138.2 is the
latest LSU.

| Class | Source | Release |
|---|---|---|
| 16S | the reference `amplicon` takes as `sortmerna_reference_idx` | Greengenes 13_8, `88_otus.fasta` |
| 18S | SILVA SSURef NR99, Eukaryota | 144 |
| 23S/28S | SILVA LSURef NR99, all domains | 138.2 |
| 5S/5.8S | Rfam families RF00001 (5S) and RF00002 (5.8S) | 15.1 |

### 16S

Pass the `reference_idx` the `amplicon` workflow already uses as `sortmerna_reference_idx`;
do not load a second copy. That reference is Greengenes 13_8 `88_otus.fasta` (10,544
sequences, deblur's positive-filter set):
`https://ftp.microbio.me/greengenes_release/gg_13_8_otus/rep_set/88_otus.fasta`, SHA-256
`c35727b30439ea51f1ed2d7857a4cf1de6905e37fbe7ec7360681d5ed9213f71`. If it is not loaded yet:

```bash
curl -fLO https://ftp.microbio.me/greengenes_release/gg_13_8_otus/rep_set/88_otus.fasta
echo "c35727b30439ea51f1ed2d7857a4cf1de6905e37fbe7ec7360681d5ed9213f71  88_otus.fasta" \
  | sha256sum -c
printf '%s\n' "$PWD/88_otus.fasta" > gg.manifest
qiita --base-url https://<host> reference load --local \
  --name greengenes-88-otus --version 13_8 --fasta-manifest "$PWD/gg.manifest"
```

### 18S

SILVA 144, `SSURef_NR99`, keeping the Eukaryota records (SILVA files organelle rRNA under
Bacteria, so none comes in):

```bash
base=https://ftp.arb-silva.de/release_144/Exports
f=SILVA_144_SSURef_NR99_tax_silva_trunc.fasta.gz
curl -fLO "$base/$f" -O "$base/$f.md5" && md5sum -c "$f.md5"
zcat "$f" | awk '/^>/ {keep = ($0 ~ /^>[^ ]+ Eukaryota;/)} keep' \
  | sed '/^>/! s/U/T/g' | gzip > silva-144-ssu-nr99-18s.fasta.gz
```

The `.md5` beside the file is SILVA's (`ccead7bba52075f5d8ba2bfab5adc4c1` when this was
written); no SHA-256 is published, so verify on download.

### 23S/28S

SILVA 138.2, `LSURef_NR99`, whole: its Bacteria and Archaea records are 23S, its
Eukaryota records 28S, so there is nothing to split.

```bash
base=https://ftp.arb-silva.de/release_138_2/Exports
f=SILVA_138.2_LSURef_NR99_tax_silva_trunc.fasta.gz
curl -fLO "$base/$f" -O "$base/$f.md5" && md5sum -c "$f.md5"
zcat "$f" | sed '/^>/! s/U/T/g' | gzip > silva-138.2-lsu-nr99-23s-28s.fasta.gz
```

SILVA's `.md5` read `97bb7c30f48dcedb4ec33f1b50542426` when this was written; verify on
download.

### 5S and 5.8S

Rfam 15.1, the full sequence sets of RF00001 and RF00002 (about 595,000 and 16,500 records),
loaded as one reference through a manifest:

```bash
base=https://ftp.ebi.ac.uk/pub/databases/Rfam/15.1/fasta_files
curl -fLO "$base/RF00001.fa.gz" -O "$base/RF00002.fa.gz"
sha256sum -c <<'EOF2'
c51060970ca8182891881787890eb706cda4c0ea499c04f874af488451e2ac0d  RF00001.fa.gz
bf9dc7aac7cc1b52a7ff117c6174ec2f13bd6a09c03a65c57915d03360257e71  RF00002.fa.gz
EOF2
for f in RF00001 RF00002; do zcat $f.fa.gz | sed '/^>/! s/U/T/g' | gzip > rfam-15.1-$f.fasta.gz; done
```

## Load the references

A class with several files takes a manifest of absolute paths, one per line. Run on a
host that sees the files:

```bash
printf '%s\n' "$PWD/rfam-15.1-RF00001.fasta.gz" "$PWD/rfam-15.1-RF00002.fasta.gz" > 5s.manifest
qiita --base-url https://<host> reference load --local \
  --name rfam-5s-5.8s --version 15.1 --fasta-manifest "$PWD/5s.manifest"
```

Repeat for `silva-ssu-nr99-18s` (version `144`) and `silva-lsu-nr99-23s-28s` (version `138.2`),
each with a one-line manifest. The load watches to `active`; record each `reference_idx`, or
find them with `qiita --base-url https://<host> reference list --active`.

## Submit

One ticket per prep_sample, with the four idx values in the context:

```bash
qiita --base-url https://<host> ticket submit \
  --action-id verify-data-type --action-version 1.0.0 --prep-sample-idx <P> \
  --context-json '{"marker_16s_reference_idx": <a>, "marker_18s_reference_idx": <b>,
    "marker_23s_28s_reference_idx": <c>, "marker_5s_5_8s_reference_idx": <d>}'
```

The runner reads the protocol from the prep_sample; submission refuses a protocol with no
threshold (BAD_INPUT). Read the result from `GET /qc-check/{prep_sample_idx}`: the `data_type` row's
`data_type_metric.marker_reference_idx` records which references were used. A re-run replaces the
row. A prep_sample whose stored reads are all empty ends `no_data` and writes nothing. One
with no stored reads ends `no_data` only when an ingest found it empty or it is an
expected-empty control; otherwise submission fails with BAD_INPUT.

The job exports the prep_sample's raw reads, so submitting needs an admin role. A reference
that a stored `data_type_metric` names cannot be deleted, with or without `force`.
