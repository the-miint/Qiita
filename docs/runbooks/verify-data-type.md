# Verifying a prep_sample's data type

For admins and operators. How `verify-data-type` classifies a prep_sample's raw reads and how
to submit it. It subsamples 10,000 reads (1,000 for a long-read protocol), scans them with nhmmer
against the Rfam 15.1 rRNA models, and writes one `data_type` QC check. Its
`prep_sample_data_type_metric` row carries the number of reads in each class and the Rfam
release and model sha256 they were classified with. The verdict comes from the prep_sample's protocol
(thresholds below, in `qiita_compute_orchestrator.jobs.marker_gene_check`).

| Protocol | Verdict |
|---|---|
| any thresholded protocol, under 1,000 subsampled reads | `info`, `insufficient_reads` |
| `short_read_amplicon`, `long_read_amplicon` | under 0.5 of the subsampled reads classified: `info`, `no_rrna_marker`; otherwise `fail`, `data_type_mismatch` when the top class holds under 0.90 of the classified reads |
| `short_read_metagenomics`, `long_read_metagenomics` | `fail`, `data_type_mismatch` at 0.05 or more of the subsampled reads classified |
| `short_read_transcriptomics` | `info` |

`no_rrna_marker` is the expected result for amplicons that are not rRNA. ITS sits in the rRNA
operon but between the genes, so it is none of the four classes.

A read is classified when the class of its best-scoring hit (E-value at most 1e-5) has hits
covering at least half the read; the classes are 16S (Rfam bacterial and archaeal SSU), 18S,
23S/28S and 5S/5.8S. The models are baked into the `hmmer-3.4-rfam-15.1-rrna.sif` image;
their build, checksum and license are in `workflows/verify-data-type/rfam-15.1-rrna.NOTICE`.

The check scans HMMs rather than aligning with SortMeRNA for cost and simplicity. Against
loaded Greengenes 13_8, SILVA 144/138.2 and Rfam 15.1 references, SortMeRNA took about 10
minutes and 6 GB peak per 10,000 reads, in a job sized at 12 to 24 GB. The nhmmer scan takes
seconds and under 50 MB (below), loads nothing, and records one model sha256 as provenance.

## Resources

Requests are in `workflows/verify-data-type/1.0.0.yaml`. nhmmer on 2 CPUs, measured in the
image on simulated reads, with 5% of the reads rRNA and with all of them rRNA (the worst case;
the 15,000 nt reads are rRNA models tiled end to end):

| Reads | Wall time, 5% rRNA | Wall time, all rRNA | Peak memory, all rRNA |
|---|---|---|---|
| 10,000 x 150 nt | 3 s | 30 s | 49 MB |
| 1,000 x 1,500 nt | 7 s | 101 s | 298 MB |
| 1,000 x 15,000 nt | 59 s | 19 min | 697 MB |

## Submit

One ticket per prep_sample, with no context:

```bash
qiita --base-url https://<host> ticket submit \
  --action-id verify-data-type --action-version 1.0.0 --prep-sample-idx <P>
```

The runner reads the protocol from the prep_sample; submission refuses a protocol with no
threshold (BAD_INPUT). Read the result from `GET /qc-check/{prep_sample_idx}`: the `data_type`
row's `data_type_metric` records the `rfam_release` and `model_sha256` it was classified with. A
re-run replaces the row. A prep_sample with under 1,000 subsampled reads is still scanned and
ends `insufficient_reads`. A prep_sample whose stored reads are all empty ends `no_data` and
writes nothing. One with no stored reads ends `no_data` only when an ingest found it empty or
it is an expected-empty control; otherwise submission fails with BAD_INPUT.

The verdict job fails the ticket if the scan used another model, HMMER version or `-Z` than
it pins; ran without an `-E` of at least 1e-5 (the job's hit cutoff) or with an option the
scan step does not pass; or has a hit for a read that is not in the subsample. The job exports the prep_sample's raw reads, so submitting needs an admin role.
