"""The analytic's relation names, and the rules about what each one is.

**Relation names here are part of the contract, not a caller's choice.**
`woltka_ogu` takes its source relation as a *quoted string literal* and resolves it
on a SEPARATE connection during bind/execute, so `OGU_INPUT_TABLE` is embedded in
the generated SQL: a caller that staged a differently-named table gets a bind error.
That separate connection also cannot see TEMP tables, registered stream relations,
or CTEs — hence every staging statement in this package creates a regular non-temp
TABLE. **Some relations are exceptions, read only on the caller's own connection and
VIEWs for the same reason** — materializing would duplicate a large relation
in RAM for one reader: `COVERAGE_ALIGNMENTS_VIEW` (read by the coverage
macros), its de novo twin, and `LABELED_RELATION` (read by the companions' checks and the COPYs).

The releases at the bottom are the other half of the same subject: which relations
are dead at which point, and what a caller runs to let go of them. On a client
machine over a large cohort the ones held past their last reader are several hundred
MB, and DuckDB's spill directory is wherever the user happened to run the CLI.
`ogu_input_statements` sequences the mid-pipeline releases inline, since the caller
iterates that sequence rather than calling each drop by hand.
"""

from __future__ import annotations

ALIGNMENT_TABLE = "alignment_slice"
# The ungated slice, staged only when a gate needs to read `cigar`. It exists
# because the gate's fail-loud checks have to see the rows the gate would DROP, and
# the alignment arrives as a one-shot Flight stream that cannot be scanned twice.
STREAMED_ALIGNMENT_TABLE = "alignment_streamed"
MAP_TABLE = "contig_to_genome"

# The de novo arm's relations, staged only for a combined table. `reconcile` owns
# every rule about them, `denovo_map_join` included; what belongs here is that they
# are SEPARATE relations rather than more rows in the ones above, because the two
# arms' maps are joined differently and one relation would leave every consumer
# picking a join shape from a column's nullness.
#
# **No name below contains another name in this module as a substring**, which the
# obvious spellings do — `denovo_alignment_slice` contains `alignment_slice`,
# `denovo_contig_to_genome` contains `contig_to_genome`. Names in this package are
# matched as substrings of generated SQL, so a containing name makes a statement
# about one arm satisfy an assertion about the other.
DENOVO_ALIGNMENT_TABLE = "denovo_alignment"
DENOVO_MAP_TABLE = "denovo_contig_genome"

# The assembled contigs' lengths, unioned across the cohort's per-run streams and
# deduplicated on `feature_idx` — see `reconcile.denovo_genome_lengths_insert_sql`.
DENOVO_CONTIG_LENGTHS_TABLE = "denovo_contig_lengths"

# The de novo arm's per-genome CheckM scores, keyed `(prep_sample_idx, genome_id)` —
# by GENOME, where every other de novo relation here is keyed by contig. CheckM scores
# the subject a genome was minted from, not the contigs in it, so a per-contig spelling
# would repeat one bin's scores once per contig in it.
DENOVO_GENOME_QUALITY_TABLE = "denovo_genome_quality"

# The de novo arm's aligned intervals, the mirror of `COVERAGE_ALIGNMENTS_VIEW` and
# a VIEW for the same reason: one reader, on this connection.
DENOVO_COVERAGE_ALIGNMENTS_VIEW = "denovo_coverage_alignments"

# The reference's per-feature lengths, as streamed. Staged only for a circular gate,
# which needs the per-feature form `circular_query_coverage` takes; the ungated and
# per-row-gated paths roll the same stream straight up to `GENOME_LENGTHS_TABLE`,
# which is all the coverage denominator needs.
FEATURE_LENGTHS_TABLE = "feature_lengths"
GENOME_LENGTHS_TABLE = "genome_lengths"

COVERAGE_ALIGNMENTS_VIEW = "cov_alignments"

# The circular gate's two arguments, both VIEWs renaming what we already hold into the
# column names `circular_query_coverage` reads. It resolves relation names on the
# caller's own connection, where a VIEW is as visible as a TABLE, so neither is
# materialized.
CIRCULAR_ALIGNMENTS_VIEW = "circ_alignments"
FEATURE_TOPOLOGY_VIEW = "feature_topology"

OGU_INPUT_TABLE = "ogu_input"

# The counts, materialized. Both the populated and the empty path land here, so the
# relabel — and every writer after it — reads one relation whose name and shape do
# not depend on whether the cohort had any alignments. Client-side only: the
# server-side job COPYs `woltka_ogu_select_sql()` straight out to Parquet and
# relabels nothing, because its output stays inside the system.
OGU_OUTPUT_TABLE = "ogu_output"
# The feature-axis counterpart: one stored value per (processed sample, feature), staged
# by the control plane from the data plane's read.
FEATURE_OUTPUT_TABLE = "feature_output"

# The label relations, each `internal key -> public handle`; which ones a relabel reads is
# its `RelabelAxis`. The genome-keyed one is named `genome` because only the OGU roll-up
# produces genome rows; a feature-keyed table labels its rows through `FEATURE_LABEL_TABLE`.
GENOME_LABEL_TABLE = "genome_label"
SAMPLE_LABEL_TABLE = "sample_label"

# `feature_idx -> feature_id`, the feature-keyed counterpart of `GENOME_LABEL_TABLE`.
FEATURE_LABEL_TABLE = "feature_label"
# Each feature's sequence, keyed by its published handle: at least `(feature, sequence,
# length, md5)`, the columns the sequences sidecar writes.
FEATURE_SEQUENCE_TABLE = "feature_sequence"

# The published shape — a VIEW, not a table, and the second exception to the
# non-temp-TABLE rule above (`COVERAGE_ALIGNMENTS_VIEW` is the first, for the same
# reason): only the caller's own connection reads it, and its one reader is a COPY.
# Materializing would hold a second full copy of the output — two VARCHARs and a
# DOUBLE per row, tens of millions of rows at cohort scale — alive at exactly the
# moment the BIOM writer is building its sparse matrix.
LABELED_RELATION = "feature_table_labeled"

# The reference's per-feature taxonomy, as streamed from the data plane's
# exclusion-aware view. A real TABLE: the reduction reads it twice (once to pick
# each genome's representative, once to take that member's ranks), and a Flight stream
# cannot be scanned twice.
TAXONOMY_TABLE = "reference_taxonomy"

# The published sidecar — a VIEW, for the reason `LABELED_RELATION` is one: nothing
# reads it except the checks and the COPY, and materializing would hold a second copy of
# the reduction's output for that. It IS evaluated twice, once per reader, which is the
# price of not holding it; the reduction runs over one row per published genome, so that
# trade is the opposite of the tree's, where the relation is the whole reference.
TAXONOMY_SIDECAR_RELATION = "feature_taxonomy"

# The reference's phylogeny as streamed from the lake. A real TABLE for two reasons:
# `shear_tree` resolves its arguments on its own connection, which cannot see a
# registered stream; and this is the largest relation in the recipe — GG2's backbone is
# ~660k nodes — so the shear's clearance drops it the moment the shear is done.
#
# Not named for the lake table it comes from, unlike `TAXONOMY_TABLE`: the
# lake's is `reference_phylogeny` exactly, and one name meaning both a caller's ticket
# argument and a local relation is a trap.
PHYLOGENY_TABLE = "phylogeny_nodes"

# The shear's two arguments, both VIEWs: `shear_tree` takes relation NAMES and resolves
# them on its own connection, where a VIEW is as visible as a TABLE, so materializing
# either would copy the biggest relation here for nothing.
SHEAR_INPUT_RELATION = "phylogeny_published_names"
SHEAR_KEEP_SET_RELATION = "phylogeny_keep_set"

# The reference's curated blocklist, resolved to feature_idx — the exclusion set the
# data plane's own contract names for a tree consumer, `tips WHERE feature_idx NOT IN
# reference_exclusion` (`qiita-data-plane/src/ducklake.rs`, `ensure_exclusion_tables`).
#
# **The tree is the one artifact here that has to apply it itself.** The alignment and
# the taxonomy arrive through exclusion-aware views, so a blocked feature is already gone
# from the table and the sidecar; the phylogeny stream has no such view,
# because anti-joining a tip's row would orphan its internal parents. So a blocked contig
# reaches this recipe with its tip intact, and nothing else would drop it.
BLOCKED_FEATURE_TABLE = "blocked_feature"

# Every de novo part's candidate placements as its ticket streamed them, each row
# with its placement's `params_hash` (`sidecar.placement_candidate_staging_sql`): the
# one relation the two placement tables below are staged from, then dropped.
PLACEMENT_CANDIDATE_STAGING_TABLE = "denovo_placement_candidate"

# Where the de novo arm's genomes sit on the reference's tree, staged for a combined
# build's tree: the current runs' candidates, one or more per placed genome
# (`sidecar.denovo_placement_table_sql`).
DENOVO_PLACEMENT_TABLE = "denovo_genome_placement"

# The prep_samples of the de novo arm whose genomes have no placement to read, and why
# (`sidecar.DENOVO_PLACEMENT_GAP_SCHEMA`), staged beside `DENOVO_PLACEMENT_TABLE`.
DENOVO_PLACEMENT_GAP_TABLE = "denovo_sample_without_placement"

# Beside the tree whose tips carry published names (`SHEAR_INPUT_RELATION`): three
# VIEWs, the placements of the PUBLISHED de novo genomes, named by their handles, in the
# shape that miint's `tree_resolve_placement` reads, the published de novo genomes with
# no placement, and those of them whose prep_sample has a placement gap with
# its reason; and the tree that the shear reads, the renamed tree with the placed
# genomes inserted as tips, a table or a view (`sidecar.resolved_tree_sql` says when).
PLACEMENT_INPUT_RELATION = "phylogeny_placements"
DENOVO_WITHOUT_PLACEMENT_RELATION = "phylogeny_denovo_without_placement"
DENOVO_PLACEMENT_GAP_RELATION = "phylogeny_denovo_placement_gap"
RESOLVED_TREE_RELATION = "phylogeny_resolved"

# The sheared tree, materialized — see `sheared_tree_table_sql`.
TREE_TABLE = "sheared_tree"


def drop_streamed_alignment_table_sql() -> str:
    """Release the streamed copy once the gate has been applied. Nothing reads it
    again, and it holds `cigar` — so on a client machine over a large cohort, keeping
    it roughly doubles the analytic's peak memory for no benefit."""
    return f"DROP TABLE {STREAMED_ALIGNMENT_TABLE}"


def drop_circular_inputs_statements() -> tuple[str, ...]:
    """Release the circular gate's two rename views and the per-feature lengths one of
    them reads, once the gate has been applied. The views go first because each reads a
    table below it, and the lengths are staged for this gate alone."""
    return (
        f"DROP VIEW {CIRCULAR_ALIGNMENTS_VIEW}",
        f"DROP VIEW {FEATURE_TOPOLOGY_VIEW}",
        f"DROP TABLE {FEATURE_LENGTHS_TABLE}",
    )


def drop_denovo_alignment_table_sql() -> str:
    """Release the de novo slice once `OGU_INPUT_TABLE` exists — the mirror of the
    reference arm's own drop, sequenced beside it by `ogu_input_statements`.

    The map and the lengths are not dropped with it, for the reason `MAP_TABLE`
    outlives `ALIGNMENT_TABLE`: they are small, and a caller may still read them.
    """
    return f"DROP TABLE {DENOVO_ALIGNMENT_TABLE}"


def drop_ogu_input_table_sql() -> str:
    """Release woltka's input once the counts exist. Dead from that point on, and
    the largest relation still standing."""
    return f"DROP TABLE {OGU_INPUT_TABLE}"


def drop_phylogeny_statements(*, resolved_is_table: bool) -> tuple[str, ...]:
    """Release the whole-reference tree and the relations over it, once the shear has
    materialized its result. Each view goes before what it reads. `resolved_is_table`
    is whether `RESOLVED_TREE_RELATION` was materialized (`sidecar.resolved_tree_sql`)."""
    return (
        f"DROP {'TABLE' if resolved_is_table else 'VIEW'} {RESOLVED_TREE_RELATION}",
        f"DROP VIEW {SHEAR_KEEP_SET_RELATION}",
        f"DROP VIEW {DENOVO_PLACEMENT_GAP_RELATION}",
        f"DROP VIEW {DENOVO_WITHOUT_PLACEMENT_RELATION}",
        f"DROP VIEW {PLACEMENT_INPUT_RELATION}",
        f"DROP VIEW {SHEAR_INPUT_RELATION}",
        f"DROP TABLE {PHYLOGENY_TABLE}",
        f"DROP TABLE {BLOCKED_FEATURE_TABLE}",
    )
