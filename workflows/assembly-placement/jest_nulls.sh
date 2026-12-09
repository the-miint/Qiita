#!/bin/bash
# JEST's two filter nulls for a krepp build's tree, in the reference-index-register
# workflow: `random-placement-uncertainty` (the pre-consensus filter's) and
# `random-placement-dispersion` (the post-consensus filter's), from the build's
# labelled.nwk that krepp_index_check hands over as `jest_tree`. Output `jest_nulls` =
# $QIITA_OUTPUT_PATH/jest_nulls/{pre_null.json,post_null.json}; krepp_index_register
# copies them into the build.
#
# 10^7 trials: what the JEST 0.4 benchmark ran its nulls at (it tried post alpha 1e-6,
# for which JEST's own default would be ceil(10/alpha) = 10^7). 10 random placements per
# trial and seed 48 are JEST's defaults, which jest_filter.py leaves in place; JEST
# refuses a null made with other settings. Measured with JEST 0.4.12 on reference 18's
# tree, 16 CPUs: 6:15 and 5:47, 17.9 GB peak, about 240 MB each.
source /opt/qiita/_lib.sh

TRIALS=10000000
TREE="$(qiita_input jest_tree)"
OUT="${QIITA_OUTPUT_PATH}/jest_nulls"
mkdir -p "${OUT}"

JEST random-placement-uncertainty -t "${TREE}" -o "${OUT}/pre_null.json" \
    --trials "${TRIALS}" -rp 10 -n "${THREADS}"
JEST random-placement-dispersion -t "${TREE}" -o "${OUT}/post_null.json" \
    --trials "${TRIALS}" -rp 10 -n "${THREADS}"

qiita_finish jest_nulls=jest_nulls
