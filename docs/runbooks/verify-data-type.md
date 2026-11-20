# Verifying a prep_sample's data type

For admins and operators. How `verify-data-type` classifies a prep_sample's raw reads and how
to submit it. It samples 10,000 reads (1,000 for a long-read protocol), scans them with nhmmer
against the Rfam 15.1 rRNA models, and writes one `data_type` QC check. Its
`prep_sample_data_type_metric` row carries the share of reads per class and the Rfam release and
model sha256 they were classified with. The verdict comes from the prep_sample's protocol
(thresholds below, in `qiita_compute_orchestrator.jobs.marker_gene_check`).

| Protocol | Verdict |
|---|---|
| any thresholded protocol, under 1,000 sampled reads | `info`, `insufficient_reads` |
| `short_read_amplicon`, `long_read_amplicon` | under 0.5 of sampled reads classified: `info`, `no_rrna_marker`; otherwise `fail`, `data_type_mismatch` when the top class holds under 0.90 of the classified reads |
| `short_read_metagenomics`, `long_read_metagenomics` | `fail`, `data_type_mismatch` at 0.05 or more of sampled reads classified |
| `short_read_transcriptomics` | `info` |

`no_rrna_marker` is the expected result for amplicons that are not rRNA. ITS sits in the rRNA
operon but between the genes, so it is none of the four classes.

A read is classified when the class of its best-scoring hit (E-value at most 1e-5) has hits
covering at least half the read; the classes are 16S (Rfam bacterial and archaeal SSU), 18S,
23S/28S and 5S/5.8S. The models are baked into the `hmmer-3.4-rfam-15.1-rrna.sif` image and
their provenance is in `workflows/verify-data-type/rfam-15.1-rrna.NOTICE`. The scan runs with
`-Z 1.5`, which the verdict job requires of the hit table, so the E-value cutoff means the same
for any read length.

## Model

The eight models (RF00177, RF01959, RF01960, RF02541, RF02540, RF02543, RF00001, RF00002) were
built with HMMER 3.4 from the Rfam 15.1 seed alignments:

```bash
esl-afetch Rfam.seed RF00177 RF01959 RF01960 RF02541 RF02540 RF02543 RF00001 RF00002 > rrna.seed.sto
hmmbuild --rna rfam_seed_rrna.hmm rrna.seed.sto
```

The file is vendored gzipped, with sha256 `b6f90923d3a2c3bb805a75ca7b70547d19dbdf0d445953c22a5c64b6e7497abd`
once decompressed; the seed alignment and the licence are in the NOTICE. It is never rebuilt at
image build, because hmmbuild stamps a date into each model. The image reports its model sha256 and
HMMER version with every scan and the verdict job checks both, so replacing the model means moving
`MODEL_SHA256` and `RFAM_RELEASE` in `jobs/marker_gene_check.py` and the checksum in the
`Apptainer.def`; tests tie the three to the vendored bytes.

## Resources

The workflow requests 2 CPUs and 4 GB for 30 minutes to sample, 2 CPUs and 2 GB for 1 hour to
scan, and 1 CPU and 2 GB for 15 minutes for the verdict, with a 4 CPU, 8 GB and 4 hour ceiling.
nhmmer takes about 50 seconds and 50 MB for 10,000 reads of 150 nt on 2 threads. Its time scales
with the residues searched; the long-read figure is an estimate, not a measurement.

## Submit

One ticket per prep_sample, with no context:

```bash
qiita --base-url https://<host> ticket submit \
  --action-id verify-data-type --action-version 1.0.0 --prep-sample-idx <P>
```

The runner reads the protocol from the prep_sample; submission refuses a protocol with no
threshold (BAD_INPUT). Read the result from `GET /qc-check/{prep_sample_idx}`: the `data_type`
row's `data_type_metric` records the `rfam_release` and `model_sha256` it was classified with. A
re-run replaces the row. A sample under 1,000 reads is still scanned and ends `insufficient_reads`.
A prep_sample whose stored reads are all empty ends `no_data` and writes nothing. One
with no stored reads ends `no_data` only when an ingest found it empty or it is an
expected-empty control; otherwise submission fails with BAD_INPUT.

The verdict job fails the ticket if the scan used another model, another HMMER version or
another `-Z` than it pins. The job exports the prep_sample's raw reads, so submitting needs an
admin role.
