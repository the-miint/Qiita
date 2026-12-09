"""The placement contract: where each subject of an assembly run sits on a reference's
tree, and the lake schema it lands in. The placer today is krepp (miint's
`place_krepp`, https://the-miint.github.io/duckdb-miint/phylogeny/); the tables name
no placer.

A placement is a `qiita.processing` row of its own (`PLACEMENT_PROCESSING_WORKFLOW`),
minted by the control plane before the first placement step from the params that
`placement_processing_params` in the control plane's `runner._placement` builds (it
lists them). A placement run is that processing applied to one prep_sample,
`(prep_sample_idx, processing_idx)`, as an assembly run is. Placements of one
assembly run with other params are other processings and keep their rows beside it.

The subjects are the ones `jobs/_assembly_subjects.py` (in the orchestrator) names.
Every contig of every subject is placed on its own; for a MAG, JEST drops the contigs
whose placements disagree with the MAG's consensus (the filter, with the cap below),
and the contigs kept are joined with `NJOIN_GAP_BASES` N between them, in
`feature_idx` order, and placed once more. A one-contig subject (an LCG, an unbinned
contig) has its contig's placement as its genome-level placement.

Six tables, each keyed by `PLACEMENT_RUN_KEY`:

- `placement_run`: one row per run: the assembly run it placed and what is not in the
  processing's params (the run's membership fingerprint, the ticket, the time, the
  placer's batching arguments).
- `placement_contig_status`: one row per subject contig, placed or not.
- `placement_contig`: every candidate edge the placer returned for a contig.
- `placement_genome_filter`: for each placed MAG contig, where JEST put it in each
  filter's null (`pre_p`, `post_p`: the null percentile JEST reports, the fraction of
  the null's scores below the contig's; JEST flags a contig whose percentile is above
  the filter's alpha), and whether it passed both. `post_p` is NULL for a contig the
  pre-consensus filter dropped: JEST scores only the contigs that pass the first
  against the second. A run placed with JEST 0.3 holds 0.3's p-values in the same
  columns; the placement's `jest_version` says which.
- `placement_genome_status`: one row per subject, placed or not.
- `placement_genome`: every candidate edge of each subject's genome-level placement.

What a row does not carry is read from the run's own rows or the assembly run
(`placement_run`'s `assembly_processing_idx`):

- a contig's length is its assembled sequence's;
- a subject's `kind` is its contigs' `placement_contig_status.kind`;
- a subject's genome-level query is, for an LCG or an unbinned contig, its one contig;
  for a MAG, its contigs (`placement_contig_status.genome_idx`) except those that were
  placed and did not pass JEST
  (`placement_contig_status.placed` and no `placement_genome_filter` row with
  `jest_pass`), or all of them where `cap_applied`. Its query's bases are those
  contigs' lengths, the N not counted.

`edge_num` is the build's edge number. Registration checked that the build numbers
its edges as the reference tree's `edge_id` does (`jobs/krepp_index_register.py`).

Neither component can import the other, so a test pins each column list here against
`qiita-data-plane/src/ducklake.rs`.
"""

from __future__ import annotations

PLACEMENT_RUN_TABLE = "placement_run"
PLACEMENT_CONTIG_STATUS_TABLE = "placement_contig_status"
PLACEMENT_CONTIG_TABLE = "placement_contig"
PLACEMENT_GENOME_FILTER_TABLE = "placement_genome_filter"
PLACEMENT_GENOME_STATUS_TABLE = "placement_genome_status"
PLACEMENT_GENOME_TABLE = "placement_genome"

# The Flight surface over the placements of a cohort's runs that a ticket names
# (`placement_genome_candidate_current` in the data plane's `ducklake.rs` says which rows),
# and its columns in order.
PLACEMENT_GENOME_CANDIDATE_TABLE = "placement_genome_candidate"
PLACEMENT_GENOME_CANDIDATE_COLUMNS: tuple[str, ...] = (
    "prep_sample_idx",
    "processing_idx",
    "genome_idx",
    "edge_num",
    "like_weight_ratio",
    "distal_length",
    "pendant_length",
    "run_status",
)
# Its `run_status`: a candidate of a current run; the one row of a run placed over a
# membership that the lake no longer holds; the one row of a cohort prep_sample with no
# run of the asked placements. The data plane's `ducklake.rs` holds the twins, which a
# test pins equal.
PLACEMENT_RUN_STATUS_CURRENT = "current"
PLACEMENT_RUN_STATUS_STALE = "stale"
PLACEMENT_RUN_STATUS_UNPLACED = "unplaced"
PLACEMENT_RUN_STATUSES = (
    PLACEMENT_RUN_STATUS_CURRENT,
    PLACEMENT_RUN_STATUS_STALE,
    PLACEMENT_RUN_STATUS_UNPLACED,
)

# Every table is replaced per placement run at registration, on the run keys that
# registration's `placement_run` file names (`flight_service::registration` in the data
# plane says why the other five borrow them). `processing_idx` is the placement's.
PLACEMENT_RUN_KEY = ("prep_sample_idx", "processing_idx")

# `qiita.processing.workflow` / `.version` of a placement: the same for both workflows
# that place (`assembly-placement`, `long-read-assembly` 1.0.3), so one placement
# resolves to one processing whichever ran it. The version is the params' shape and
# the placement method that no param names (the subjects, the N join); a change to
# either is a new version.
PLACEMENT_PROCESSING_WORKFLOW = "placement"
PLACEMENT_PROCESSING_VERSION = "1"

# The placer, as the processing params name it.
PLACER_KREPP = "krepp"

# The placer arguments that change the result and that the steps set, as the
# processing params record them and the steps pass them. Empty: the placer's defaults
# for its version. The batching arguments (`batch_size`, `batch_bases`) are not here;
# they are recorded on `placement_run`.
PLACER_SETTINGS: dict[str, str] = {}

# The runner bindings a placement step reads: the placement's processing_idx, and the
# settings the steps apply that the placement was minted for. Each setting's binding
# is named as its key in the processing params, and the runner binds it from the
# params it minted. Each step that loads the placer checks the placer version against
# the one it loads. Which step records the settings and which refuses a record that
# differs from what it was bound is `jobs/_placement.CONTIG_PLACE_SETTINGS` in the
# orchestrator.
PLACEMENT_PROCESSING_IDX_BINDING = "placement_processing_idx"
PLACER_VERSION_BINDING = "placer_version"
JEST_VERSION_BINDING = "jest_version"
JEST_PRE_ALPHA_BINDING = "jest_pre_alpha"
JEST_POST_ALPHA_BINDING = "jest_post_alpha"
NJOIN_GAP_BASES_BINDING = "njoin_gap_bases"
PLACEMENT_SETTING_BINDINGS = (
    PLACER_VERSION_BINDING,
    JEST_VERSION_BINDING,
    JEST_PRE_ALPHA_BINDING,
    JEST_POST_ALPHA_BINDING,
    NJOIN_GAP_BASES_BINDING,
)

# The JEST the `jest_filter` image holds (`workflows/assembly-placement/jest.def`, whose
# `version` label a test pins to this).
JEST_VERSION = "0.4.13"

# JEST's two filters (pre-consensus and post-consensus) and the cap, as agreed with
# the JEST developers: a contig is dropped when either filter flags it (its null
# percentile is above that filter's alpha), unless
# the contigs dropped from a MAG would hold more than the cap fraction of the MAG's
# bases, its unplaced contigs included, in which case none is dropped. The fraction is
# a ticket input (`CAP_FRACTION_BINDING`; the workflow YAMLs carry its default).
JEST_PRE_ALPHA = 0.01
JEST_POST_ALPHA = 1e-5
CAP_COMPARISON = ">"

# The workflow context key holding the cap fraction, a number in (0, 1].
CAP_FRACTION_BINDING = "cap_fraction"

# The default cap fraction: the placing workflows' declared default (their YAMLs'
# `cap_fraction`); a test pins the two equal.
DEFAULT_CAP_FRACTION = 0.33


def require_cap_fraction(value: object) -> float:
    """The cap fraction as a float; raises ValueError unless it is a number in (0, 1]."""
    if isinstance(value, bool):
        raise ValueError(f"cap_fraction {value!r} is not a number")
    fraction = float(value)  # ValueError / TypeError for a non-number
    if not 0 < fraction <= 1:
        raise ValueError(f"cap_fraction {fraction} is not in (0, 1]")
    return fraction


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


def cap_applied_sql(dropped_bases: str, mag_bases: str, cap_fraction: float) -> str:
    """A SQL boolean over two SQL expressions: whether the cap at `cap_fraction` applies
    to a MAG whose filters would drop `dropped_bases` of its `mag_bases` (unplaced
    contigs included), so that none of its contigs is dropped."""
    fraction = require_cap_fraction(cap_fraction)
    return f"({dropped_bases} {CAP_COMPARISON} {fraction!r} * {mag_bases})"


# The files `contig_place` hands the JEST image in its `jest_inputs` directory, and the
# files the image writes into `jest_result`. The image's driver
# (`workflows/assembly-placement/jest_filter.py`) cannot import this module; a test pins
# its copies.
JEST_SETTINGS_FILE = "settings.json"
JEST_FILTER_FILE = "filter.parquet"
JEST_CONSENSUS_FILE = "consensus.parquet"

# N between two kept contigs of a MAG in its joined query.
NJOIN_GAP_BASES = 100

_RUN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("prep_sample_idx", "BIGINT"),
    ("processing_idx", "BIGINT"),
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
    ("assembly_processing_idx", "BIGINT"),
    # The reference the build belongs to: a reference delete deletes its placements by
    # it (`flight_service::lake_edit` in the data plane).
    ("reference_idx", "BIGINT"),
    # The placer's batching arguments, per call (`njoin_` before the joined call's).
    ("placer_batch_settings", "MAP(VARCHAR, VARCHAR)"),
    ("membership_fingerprint", "VARCHAR"),
    ("work_ticket_idx", "BIGINT"),
    ("placed_at", "TIMESTAMP WITH TIME ZONE"),
)

# `genome_idx` and `kind` hold the subject and kind from the contig's membership row
# when it was placed. They are stored, not read from `assembly_membership`, because
# the control plane adds membership rows on a re-run under the same assembly
# processing and removes none, so a contig can later belong to more than one subject
# there.
PLACEMENT_CONTIG_STATUS_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("feature_idx", "BIGINT"),
    ("genome_idx", "BIGINT"),
    ("kind", "VARCHAR"),
    ("placed", "BOOLEAN"),
    ("n_candidates", "INTEGER"),
)

PLACEMENT_CONTIG_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("feature_idx", "BIGINT"),
    *_CANDIDATE_COLUMNS,
)

PLACEMENT_GENOME_FILTER_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("genome_idx", "BIGINT"),
    ("feature_idx", "BIGINT"),
    ("pre_p", "DOUBLE"),
    ("post_p", "DOUBLE"),
    ("jest_pass", "BOOLEAN"),
)

# `cap_applied` is NULL for a subject JEST does not read (LCG, UNBINNED);
# `jest_consensus_edge` is NULL for those and for a MAG JEST gave no consensus (no
# contig passed the pre-consensus filter).
PLACEMENT_GENOME_STATUS_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("genome_idx", "BIGINT"),
    ("placed", "BOOLEAN"),
    ("cap_applied", "BOOLEAN"),
    ("jest_consensus_edge", "BIGINT"),
)

PLACEMENT_GENOME_COLUMNS: tuple[tuple[str, str], ...] = (
    *_RUN_COLUMNS,
    ("genome_idx", "BIGINT"),
    *_CANDIDATE_COLUMNS,
)

PLACEMENT_TABLES: dict[str, tuple[tuple[str, str], ...]] = {
    PLACEMENT_RUN_TABLE: PLACEMENT_RUN_COLUMNS,
    PLACEMENT_CONTIG_STATUS_TABLE: PLACEMENT_CONTIG_STATUS_COLUMNS,
    PLACEMENT_CONTIG_TABLE: PLACEMENT_CONTIG_COLUMNS,
    PLACEMENT_GENOME_FILTER_TABLE: PLACEMENT_GENOME_FILTER_COLUMNS,
    PLACEMENT_GENOME_STATUS_TABLE: PLACEMENT_GENOME_STATUS_COLUMNS,
    PLACEMENT_GENOME_TABLE: PLACEMENT_GENOME_COLUMNS,
}
