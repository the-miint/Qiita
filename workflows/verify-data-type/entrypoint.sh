#!/bin/bash
# Scan the subsampled reads against the baked Rfam rRNA models.
#
# Input  `marker_sample_fasta` -- the reads, headed by sequence_idx
# Output `marker_hits`  -- nhmmer's raw --tblout
#        `marker_model` -- the model's sha256 and the HMMER version line
#
# Workaround for duckdb-miint#56: miint has no HMMER search yet (docs/duckdb-miint.md).
# -E 1e-3 reports a looser set than the cutoff the verdict job applies.
source /opt/qiita/_lib.sh

SAMPLE="$(qiita_input marker_sample_fasta)"

if [[ ! -f "${QIITA_MARKER_MODEL}" ]]; then
    echo "model missing from the image: ${QIITA_MARKER_MODEL}" >&2
    exit 64
fi

micromamba run -n hmmer nhmmer \
    -o /dev/null \
    --tblout "${QIITA_OUTPUT_PATH}/marker_hits.tbl" \
    -E 1e-3 \
    -Z 1.5 \
    --cpu "${THREADS}" \
    "${QIITA_MARKER_MODEL}" \
    "${SAMPLE}"

# Written per scan so the verdict job can compare the hash and version line to its own constants.
HMMER_VERSION_LINE="$(micromamba run -n hmmer nhmmer -h | sed -n '2s/^# \(HMMER [^;]*\);.*/\1/p')"
jq -n \
    --arg sha "$(sha256sum "${QIITA_MARKER_MODEL}" | cut -d' ' -f1)" \
    --arg version "${HMMER_VERSION_LINE}" \
    '{model_sha256: $sha, hmmer_version: $version}' > "${QIITA_OUTPUT_PATH}/marker_model.json"

qiita_finish marker_hits=marker_hits.tbl marker_model=marker_model.json
