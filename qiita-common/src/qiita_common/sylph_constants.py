"""sylph profiling constants shared across components.

The `sylph-profile` workflow profiles one prep_sample's masked reads against a
reference's sylph database (`build-sylph-index`). Its `sylph_profile` job
(compute orchestrator) stages the lake table under the name below, and the control
plane hashes the settings below into the run's processing identity, so the job and
the identity cannot disagree on what was run.
"""

# One row per (prep_sample_idx, processing_idx, genome_idx) sylph reported. The
# register-files target, under its file stem.
SYLPH_PROFILE_TABLE = "sylph_profile"
SYLPH_PROFILE_BASENAME = f"{SYLPH_PROFILE_TABLE}.parquet"

# action_context keys. The mask key is prefixed because a step param naming
# `mask_idx` is the runner's signal to mint a mask (`runner._mask`), and this
# workflow consumes one.
SYLPH_MASK_IDX_BINDING = "sylph_mask_idx"
SYLPH_REFERENCE_IDX_BINDING = "sylph_reference_idx"
# The `/feature-table` parameter naming that reference by its (name, version).
SYLPH_REFERENCE_PARAMETER = "sylph_reference"

# Bound by the runner before the step loop: the sylph database the ticket profiles
# against, and its `qiita.reference_index` row, which the processing params hash.
SYLPH_INDEX_PATH_BINDING = "sylph_index_path"
SYLPH_REFERENCE_INDEX_IDX_BINDING = "sylph_reference_index_idx"

# The k-mer size and FracMinHash rate `sylph_profile` sketches reads at: it takes
# neither as an argument. A database built at another k, or below the reads' c, ends
# the process instead of raising (duckdb-miint#566), so the control plane refuses
# such a database before dispatch, and `build-sylph-index` builds at these. The keys
# are the ones `build-sylph-index` records them under in `reference_index.params`.
SYLPH_PROFILE_K = 31
SYLPH_PROFILE_C = 200
SYLPH_PARAM_K = "k"
SYLPH_PARAM_C = "c"

# The `reference_index.params` key holding the work ticket that built a database. Of a
# reference's sylph databases the one built by the newest ticket is read: a redrive of
# an older build ticket registers later, and its exclusion set is the one its first
# dispatch took, so registration order does not say which build is current.
SYLPH_BUILD_TICKET_PARAM = "work_ticket_idx"

# `sylph_profile`'s settings, passed explicitly so that the processing params record
# what the run used: miint's documented defaults
# (https://the-miint.github.io/duckdb-miint/profiling/#sylph_profile) except
# `estimate_unknown`, which is on, so `sequence_abundance` is each genome's share of
# all the reads and the share sylph could not explain is 100 minus their sum (what the
# flag changes: duckdb-miint#574). `min_ani` is left to sylph's own default, as miint's
# docs leave it.
SYLPH_PROFILE_SETTINGS: dict[str, int | float | bool] = {
    "min_number_kmers": 10,
    "min_contain": 7,
    "min_count_correct": 3.0,
    "screen_ani": 0.85,
    "estimate_unknown": True,
    "dedup_paired_reads": True,
    "dedup_fpr": 0.0001,
}
