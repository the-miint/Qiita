#!/bin/bash
# Scan the sampled reads against the baked Rfam rRNA models.
#
# Input  `marker_sample_fasta` -- the reads, headed by sequence_idx
# Output `marker_hits`  -- nhmmer's raw --tblout; jobs/marker_gene_check.py applies the hit rule
#        `marker_model` -- the sha256 of the model and the HMMER version line of the image that
#                          ran, which the verdict job checks against its pinned constants
#
# -Z fixes the database size (Mb, both strands), so an E-value cutoff means the same for every
# input; the verdict job refuses a tblout whose option line lacks it (HMMER_Z_MB).
# -E 1e-3 only bounds what is reported; the cutoff is applied in the verdict job.
source /opt/qiita/_lib.sh

SAMPLE="$(qiita_input marker_sample_fasta)"

if [[ ! -f "${QIITA_MARKER_MODEL}" ]]; then
    echo "model missing from the image: ${QIITA_MARKER_MODEL}" >&2
    exit 64
fi

HITS="${QIITA_OUTPUT_PATH}/marker_hits.tbl"

micromamba run -n hmmer nhmmer \
    -o /dev/null \
    --tblout "${HITS}" \
    -E 1e-3 \
    -Z 1.5 \
    --cpu "${THREADS}" \
    "${QIITA_MARKER_MODEL}" \
    "${SAMPLE}"

if [[ ! -f "${HITS}" ]]; then
    echo "nhmmer produced no output file at ${HITS}" >&2
    exit 70
fi

HMMER_VERSION_LINE="$(micromamba run -n hmmer nhmmer -h | sed -n '2s/^# \(HMMER [^;]*\);.*/\1/p')"
jq -n \
    --arg sha "$(sha256sum "${QIITA_MARKER_MODEL}" | cut -d' ' -f1)" \
    --arg version "${HMMER_VERSION_LINE}" \
    '{model_sha256: $sha, hmmer_version: $version}' > "${QIITA_OUTPUT_PATH}/marker_model.json"

qiita_finish marker_hits=marker_hits.tbl marker_model=marker_model.json
