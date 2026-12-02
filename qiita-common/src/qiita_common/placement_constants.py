"""The placement contract: where each subject of an assembly run sits on a reference's
tree, by krepp (miint's `place_krepp`,
https://the-miint.github.io/duckdb-miint/phylogeny/), and the lake schema it lands in.

A placement run places one assembly run, `(prep_sample_idx, processing_idx)`, on one
krepp build, `reference_index_idx` (a `qiita.reference_index` row of `reference_idx`).
The subjects are the ones gene calling uses (`jobs/_assembly_subjects.py` in the
orchestrator). Every contig of every subject is placed on its own; for a MAG, JEST
drops the contigs whose placements disagree with the MAG's consensus (the filter, with
the cap below), and the contigs kept are joined with `NJOIN_GAP_BASES` N between them,
in `feature_idx` order, and placed once more. A one-contig subject (an LCG, an unbinned
contig) has its contig's placement as its genome-level placement.

Every subject contig and every subject gets an outcome row, placed or not
(`contig_placement_status`, `genome_placement_status`); `placement_load` refuses a run
that lacks one.

Six tables, each carrying the run key and `reference_idx`:

- `placement_run`: one row per run: what was placed with what. Never empty, so the
  other five take their replace keys from it (they may be empty).
- `contig_placement_status`: one row per subject contig.
- `contig_placement`: every candidate edge `place_krepp` returned for a contig.
- `genome_placement_filter`: JEST's p-values for each placed MAG contig, and whether
  it was kept.
- `genome_placement_status`: one row per subject.
- `genome_placement`: every candidate edge of each subject's genome-level placement.

`edge_num` is the build's edge number, which registration checked is the reference
tree's `edge_id` (`jobs/krepp_index_register.py`).

Neither component can import the other, so a test pins each column list here against
`qiita-data-plane/src/ducklake.rs`.
"""

from __future__ import annotations

PLACEMENT_RUN_TABLE = "placement_run"
CONTIG_PLACEMENT_STATUS_TABLE = "contig_placement_status"
CONTIG_PLACEMENT_TABLE = "contig_placement"
GENOME_PLACEMENT_FILTER_TABLE = "genome_placement_filter"
GENOME_PLACEMENT_STATUS_TABLE = "genome_placement_status"
GENOME_PLACEMENT_TABLE = "genome_placement"

# Every table is replaced per placement run at registration, on the run keys that
# registration's `placement_run` file names: a run's tables other than placement_run
# can be empty (no subject placed, no MAG), and an empty file names no run.
PLACEMENT_RUN_KEY = ("prep_sample_idx", "processing_idx", "reference_index_idx")

# JEST's two filters (pre-consensus and post-consensus) and the cap, as settled with
# the JEST developers: a contig is dropped when either p-value is above its alpha, unless
# the contigs dropped from a MAG would hold more than CAP_FRACTION of the MAG's bases,
# its unplaced contigs included, in which case none is dropped.
# The JEST the `jest_filter` image holds (`workflows/assembly-placement/jest.def`, whose
# `version` label a test pins to this), as `placement_run.jest_version` records it.
JEST_VERSION = "0.3.2+139e3541b3"
JEST_PRE_ALPHA = 0.001
JEST_POST_ALPHA = 1e-5
CAP_FRACTION = 0.33
CAP_COMPARISON = ">"
CAP_DENOMINATOR = "all_mag_bases"


# The membership a placement run placed, as `placement_run.membership_fingerprint`:
# the sha256 of the run's membership rows `(feature_idx, kind, bin_id)`, sorted.
# `genome_idx` is not part of it, so stamping genomes on an existing run's rows does
# not make its placements stale; a re-assembly that changes which contigs the run
# holds, or which subject one belongs to, does. The `*_current` lake macros
# (`qiita-data-plane/src/ducklake.rs`) compute the same expression over the lake's
# `assembly_membership`; a test pins the two texts equal.
MEMBERSHIP_FINGERPRINT_SQL = (
    "sha256(string_agg(feature_idx::VARCHAR || chr(9) || kind || chr(9) || bin_id, chr(10)"
    " ORDER BY feature_idx, kind, bin_id))"
)


def cap_applied_sql(dropped_bases: str, mag_bases: str) -> str:
    """A SQL boolean over two SQL expressions: whether the cap applies to a MAG whose
    filters would drop `dropped_bases` of its `mag_bases` (unplaced contigs
    included), so that none of its contigs is dropped."""
    return f"({dropped_bases} {CAP_COMPARISON} {CAP_FRACTION} * {mag_bases})"


# N between two kept contigs of a MAG in its joined query.
NJOIN_GAP_BASES = 100

_RUN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("prep_sample_idx", "BIGINT"),
    ("processing_idx", "BIGINT"),
    ("reference_index_idx", "BIGINT"),
    ("reference_idx", "BIGINT"),
)

_CANDIDATE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("edge_num", "BIGINT"),
    ("likelihood", "DOUBLE"),
    ("like_weight_ratio", "DOUBLE"),
    ("distal_length", "DOUBLE"),
    ("pendant_length", "DOUBLE"),
    ("distance", "DOUBLE"),
)

# All lists in DDL ORDER with DDL TYPES: the staging Parquet is registered into the
# table as it is, and one ordered or typed differently is a load error.
PLACEMENT_RUN_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("build_label", "VARCHAR"),
    # The krepp that wrote the build (its metadata texts) and the one that placed;
    # the two may differ.
    ("build_krepp_version", "VARCHAR"),
    ("placer_krepp_version", "VARCHAR"),
    ("place_krepp_settings", "MAP(VARCHAR, VARCHAR)"),
    ("jest_version", "VARCHAR"),
    ("jest_null_sha256", "VARCHAR"),
    ("pre_alpha", "DOUBLE"),
    ("post_alpha", "DOUBLE"),
    ("cap_fraction", "DOUBLE"),
    ("cap_comparison", "VARCHAR"),
    ("cap_denominator", "VARCHAR"),
    ("njoin_gap_bases", "INTEGER"),
    ("membership_fingerprint", "VARCHAR"),
    ("work_ticket_idx", "BIGINT"),
    ("placed_at", "TIMESTAMP WITH TIME ZONE"),
    ("n_subject_contigs", "BIGINT"),
    ("n_contigs_placed", "BIGINT"),
    ("n_subjects", "BIGINT"),
    ("n_subjects_placed", "BIGINT"),
)

CONTIG_PLACEMENT_STATUS_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("feature_idx", "BIGINT"),
    ("genome_idx", "BIGINT"),
    ("kind", "VARCHAR"),
    ("bp", "BIGINT"),
    ("placed", "BOOLEAN"),
    ("n_candidates", "INTEGER"),
)

CONTIG_PLACEMENT_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("feature_idx", "BIGINT"),
    *_CANDIDATE_COLUMNS,
)

# `post_p` is NULL for a contig the pre-consensus filter dropped: JEST computes the
# post-consensus p-value only for the contigs that pass the first filter.
GENOME_PLACEMENT_FILTER_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("genome_idx", "BIGINT"),
    ("feature_idx", "BIGINT"),
    ("pre_p", "DOUBLE"),
    ("post_p", "DOUBLE"),
    ("jest_pass", "BOOLEAN"),
)

# `cap_applied` and `jest_consensus_edge` are NULL for a subject JEST does not read
# (LCG, UNBINNED); `n_contigs` and `bp_placed` describe the genome-level query.
GENOME_PLACEMENT_STATUS_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("genome_idx", "BIGINT"),
    ("kind", "VARCHAR"),
    ("placed", "BOOLEAN"),
    ("n_contigs", "INTEGER"),
    ("bp_placed", "BIGINT"),
    ("cap_applied", "BOOLEAN"),
    ("jest_consensus_edge", "BIGINT"),
)

GENOME_PLACEMENT_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("genome_idx", "BIGINT"),
    *_CANDIDATE_COLUMNS,
)

PLACEMENT_TABLES: dict[str, tuple[tuple[str, str], ...]] = {
    PLACEMENT_RUN_TABLE: PLACEMENT_RUN_COLUMNS,
    CONTIG_PLACEMENT_STATUS_TABLE: CONTIG_PLACEMENT_STATUS_COLUMNS,
    CONTIG_PLACEMENT_TABLE: CONTIG_PLACEMENT_COLUMNS,
    GENOME_PLACEMENT_FILTER_TABLE: GENOME_PLACEMENT_FILTER_COLUMNS,
    GENOME_PLACEMENT_STATUS_TABLE: GENOME_PLACEMENT_STATUS_COLUMNS,
    GENOME_PLACEMENT_TABLE: GENOME_PLACEMENT_COLUMNS,
}
