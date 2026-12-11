"""Amplicon constants shared across components.

The amplicon workflow's `amplicon_load` job (compute orchestrator) stages the
DuckLake tables under these names; register-files then loads each into the lake
under its file stem. The names live here so the writer and any control-plane
reader of the same lake tables share one spelling without seeing each other's
code.
"""

# One row per (prep_sample_idx, processing_idx, feature_idx) with its count. The
# WRITE target (register-files); reads use the exclusion-aware view below.
AMPLICON_MEMBERSHIP_TABLE = "amplicon_membership"
# The read surface: `amplicon_membership` with blocked features excluded (data plane
# `ensure_exclusion_tables`), mirroring `alignment_visible`.
AMPLICON_MEMBERSHIP_VISIBLE_TABLE = "amplicon_membership_visible"
# One row per ASV feature_idx: its sequence hash, length, and the sequence itself.
# An ASV is short (a single 64 KB chunk at most), so its bytes are stored inline here
# rather than in a separate chunk table — unlike a reference genome, which is chunked.
AMPLICON_SEQUENCE_TABLE = "amplicon_sequence"

# action_context keys of the amplicon knobs, which the processing params hash.
TRIM_BINDING = "trim"
ORIENT_PRIMER_BINDING = "orient_primer"
# The loaded sequence_reference SortMeRNA filters against, by reference_idx.
SORTMERNA_REFERENCE_IDX_BINDING = "sortmerna_reference_idx"
# The `/feature-table` parameter naming that reference by its (name, version).
SORTMERNA_REFERENCE_PARAMETER = "sortmerna_reference"

# register-files names a staged table after its file stem.
AMPLICON_MEMBERSHIP_BASENAME = f"{AMPLICON_MEMBERSHIP_TABLE}.parquet"
AMPLICON_SEQUENCE_BASENAME = f"{AMPLICON_SEQUENCE_TABLE}.parquet"
