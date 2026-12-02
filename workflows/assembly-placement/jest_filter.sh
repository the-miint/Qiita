#!/bin/bash
# JEST's outlier filters over each MAG's contig placements (jest_filter.py says what
# it reads and writes). Output `jest_result` = $QIITA_OUTPUT_PATH/jest_result.
source /opt/qiita/_lib.sh

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

python3 /opt/qiita/jest_filter.py "${PARAMS_JSON}" "${QIITA_OUTPUT_PATH}" "${WORK}" "${THREADS}"

qiita_finish jest_result=jest_result
