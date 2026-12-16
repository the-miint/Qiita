"""The companions to a published table: the taxonomy sidecar, the sheared tree, and each
feature's sequence.

Each is named from the same `exported_feature` mint the table's rows are, so
`feature_id` is the join key across the bundle — which is what makes them joinable to
the table rather than merely shipped beside it.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..placement_constants import (
    PLACEMENT_RUN_STATUS_CURRENT,
    PLACEMENT_RUN_STATUS_STALE,
    PLACEMENT_RUN_STATUS_UNPLACED,
    PLACEMENT_RUN_STATUSES,
)
from ..sql import cast_projection
from ..taxonomy import (
    RANK_COLUMNS,
    genome_representative_taxonomy_select_sql,
    prefixed_rank_columns_sql,
    rank_columns_sql,
)
from .label import published_membership_sql
from .relations import (
    BLOCKED_FEATURE_TABLE,
    DENOVO_MAP_TABLE,
    DENOVO_PLACEMENT_GAP_RELATION,
    DENOVO_PLACEMENT_GAP_TABLE,
    DENOVO_PLACEMENT_TABLE,
    DENOVO_WITHOUT_PLACEMENT_RELATION,
    FEATURE_LABEL_TABLE,
    FEATURE_SEQUENCE_TABLE,
    GENOME_LABEL_TABLE,
    LABELED_RELATION,
    PHYLOGENY_TABLE,
    PLACEMENT_CANDIDATE_STAGING_TABLE,
    PLACEMENT_INPUT_RELATION,
    RESOLVED_TREE_RELATION,
    SHEAR_INPUT_RELATION,
    SHEAR_KEEP_SET_RELATION,
    TAXONOMY_SIDECAR_RELATION,
    TAXONOMY_TABLE,
    TREE_TABLE,
    drop_phylogeny_statements,
)

# What the sidecar carries: the SAME `feature_id` the table's rows are named with, and
# the eight ranks. One file joinable to the other on one column, which is the whole
# reason both are labeled from one mint.
#
# No `genome_idx`, and no lineage string. The string form would be lossy in a way the
# columns are not — see `qiita_common.taxonomy.genome_lineage_select_sql`.
# Names only, unlike `TREE_SCHEMA` and `LABELED_SCHEMA`: those carry types because a
# builder writes `CAST(NULL AS …)` from them for an empty result. The sidecar has no such
# path — it is as wide as the table, and an empty table's sidecar is an empty COPY of a
# relation that already has the right types.
TAXONOMY_SIDECAR_COLUMNS = ("feature_id", *RANK_COLUMNS)

# The columns of the phylogeny stream we read. `name` matters for INTERNAL nodes, which
# keep theirs; `feature_idx` is what resolves a tip to the genome whose row the table
# published. `reference_idx` is not read — the ticket is already scoped to one reference,
# so it is a whole tree's worth of a constant.
PHYLOGENY_COLUMNS = (
    "node_index",
    "parent_index",
    "name",
    "branch_length",
    "edge_id",
    "is_tip",
    "feature_idx",
)

# What the published tree carries: `shear_tree`'s own output columns, in its order and
# with the types it returns (measured — see `docs/duckdb-miint.md`).
# `node_index`/`parent_index` are the SHEAR's 0-based reindexing rather than anything of
# ours, and they are how a tree expresses its shape; `edge_id` is the reference's edge
# numbering, the handle back to its placements — either the numbering a jplace-decorated
# Newick arrived with or the one Qiita minted for a tree that had none (see "Edge
# numbering" in `docs/architecture/reference-data.md`), which a consumer cannot tell
# apart and does not need to: within one reference it is one numbering either way. It is
# carried from BEFORE the shear, unlike the `node_index` beside it, which the shear
# reindexes. A de novo genome's tip, and the node that its placement split an edge at,
# are not edges of the reference's tree: miint gives each a NULL `edge_id`
# (https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements).
# No `feature_idx` — a tip is named with the handle its row in the table carries.
#
# The types are written out only because the empty path below has to produce them without
# the shear; the populated path takes them from `shear_tree`.
TREE_SCHEMA = {
    "node_index": "BIGINT",
    "name": "VARCHAR",
    "branch_length": "DOUBLE",
    "edge_id": "BIGINT",
    "parent_index": "BIGINT",
    "is_tip": "BOOLEAN",
}
TREE_COLUMNS = tuple(TREE_SCHEMA)


def taxonomy_table_sql(source: str) -> str:
    """Materialize the streamed per-feature taxonomy into `TAXONOMY_TABLE`.

    `source` is the caller's stream relation. Projected to `feature_idx` plus the eight
    ranks: the stream also carries `reference_idx` and `ncbi_taxon_id`, which nothing
    reads, and holding them costs a column per row that the read returns.
    """
    return f"CREATE TABLE {TAXONOMY_TABLE} AS {_taxonomy_projection(source)}"


def taxonomy_append_sql(source: str) -> str:
    """Add a further read of the taxonomy to `TAXONOMY_TABLE` (`taxonomy_table_sql`
    created it), projected the same way."""
    return f"INSERT INTO {TAXONOMY_TABLE} {_taxonomy_projection(source)}"


def _taxonomy_projection(source: str) -> str:
    return f"SELECT feature_idx, {rank_columns_sql()} FROM {source}"


def taxonomy_sidecar_sql() -> str:
    """Define `TAXONOMY_SIDECAR_RELATION`: one row per PUBLISHED row of the table, named
    the same way, carrying its genome's ranks with the source prefixes restored.

    Scoped to `GENOME_LABEL_TABLE` on both sides, which is what makes the sidecar exactly
    as wide as the table — see `published_membership_sql` for the member set and why the
    restriction matters.
    """
    reduction = genome_representative_taxonomy_select_sql(
        member_genome=f"({published_membership_sql()})", taxonomy=TAXONOMY_TABLE
    )
    return (
        f"CREATE VIEW {TAXONOMY_SIDECAR_RELATION} AS "
        f"SELECT g.feature_id, {prefixed_rank_columns_sql(alias='r')} "
        f"FROM ({reduction}) r "
        f"JOIN {GENOME_LABEL_TABLE} g ON g.genome_idx = r.genome_idx"
    )


def feature_taxonomy_sidecar_sql() -> str:
    """The feature-axis twin of `taxonomy_sidecar_sql`: one row per labeled feature,
    carrying its own ranks.

    No genome-representative reduction: on this axis the feature is the taxonomic unit, so
    the label joins straight to its own taxonomy row on `feature_idx`. LEFT, so a feature
    the reference does not classify stays present with NULL ranks, keeping one row per
    label.
    """
    return (
        f"CREATE VIEW {TAXONOMY_SIDECAR_RELATION} AS "
        f"SELECT l.feature_id, {prefixed_rank_columns_sql(alias='t')} "
        f"FROM {FEATURE_LABEL_TABLE} l "
        f"LEFT JOIN {TAXONOMY_TABLE} t ON t.feature_idx = l.feature_idx"
    )


@dataclass(frozen=True)
class TaxonomyClearance:
    """Evidence that `check_taxonomy_diagnostics` ran and passed, plus the sidecar's row
    count so a caller can report the size without counting it again.

    `taxonomy_copy_sql` takes one for the same reason `labeled_relation_sql` takes a
    `LabelClearance`: a sidecar that does not line up with the table it accompanies is
    a file people will join anyway.
    """

    rows: int


def taxonomy_diagnostics_sql(
    published: str = GENOME_LABEL_TABLE, repeated: str | None = None
) -> str:
    """One row for `check_taxonomy_diagnostics`, over the sidecar and the label set it
    must match: `published`, one row per published feature (the genome labels by
    default), and `repeated`, a query counting the taxonomy's rows beyond one per
    feature (`repeated_features_sql` by default)."""
    return (
        f"SELECT (SELECT count(*) FROM {published}) AS published_rows, "
        f"({repeated or repeated_features_sql()}) AS repeated_features, "
        f"count(*) AS taxonomy_rows, "
        f"count(DISTINCT feature_id) AS taxonomy_feature_ids, "
        f"count(*) FILTER (WHERE feature_id IS NULL) AS unnamed_rows "
        f"FROM {TAXONOMY_SIDECAR_RELATION}"
    )


def repeated_features_sql() -> str:
    """How many rows `TAXONOMY_TABLE` holds beyond one per feature."""
    return f"SELECT count(*) - count(DISTINCT feature_idx) FROM {TAXONOMY_TABLE}"


def refuse_repeated_features(repeated_features: int) -> None:
    """Refuse a taxonomy that holds more than one row for some feature: a malformed
    reference."""
    if repeated_features:
        raise ValueError(
            f"this reference's taxonomy holds more than one row for {repeated_features} "
            f"feature(s), which ingest writes one-to-one, so the reference is malformed. "
            f"Two rows for one feature can disagree, and choosing between them silently "
            f"would publish an arbitrary lineage."
        )


def check_taxonomy_diagnostics(
    *,
    published_rows: int,
    repeated_features: int,
    taxonomy_rows: int,
    taxonomy_feature_ids: int,
    unnamed_rows: int,
) -> TaxonomyClearance:
    """Refuse a sidecar that does not describe the table beside it, and return the
    clearance `taxonomy_copy_sql` requires.

    Every fault here is silent in the file: a short sidecar reads as "those rows are
    unclassified", a duplicated one double-counts under any join, and a NULL name joins
    to nothing. An unclassified row is not one of these — it is present with NULL ranks,
    which is a different statement and a legitimate one.
    """
    # Checked on the streamed taxonomy rather than on the sidecar, because the genome
    # axis's reduction resolves a repeat to one row and so cannot show it downstream; see
    # `genome_representative_taxonomy_select_sql`.
    refuse_repeated_features(repeated_features)
    if unnamed_rows:
        raise ValueError(
            f"{unnamed_rows} taxonomy rows carry no feature_id, so nothing could join "
            f"them to the table. The sidecar is named from the same label relation the "
            f"table is, so this means that relation gained a NULL handle."
        )
    if taxonomy_rows != published_rows:
        raise ValueError(
            f"the taxonomy sidecar describes {taxonomy_rows} rows but the table "
            f"publishes {published_rows}. A sidecar shorter than its table reads as "
            f"though the missing rows were unclassified — an unclassified row is "
            f"present here with NULL ranks — and a longer one describes rows nobody "
            f"can find."
        )
    if taxonomy_feature_ids != taxonomy_rows:
        raise ValueError(
            f"{taxonomy_rows} taxonomy rows carry only {taxonomy_feature_ids} distinct "
            f"feature_ids, so joining the sidecar to the table would multiply the rows "
            f"it duplicates. Each published row takes its lineage from one feature, so a "
            f"repeat means the reference's taxonomy holds more than one row for one "
            f"feature."
        )
    return TaxonomyClearance(rows=taxonomy_rows)


def phylogeny_table_sql(source: str) -> str:
    """Materialize the streamed phylogeny into `PHYLOGENY_TABLE`.

    **A tip's own name is dropped on the way in.** Nothing downstream reads it — the
    shear renames every tip from the mint, and an unpublished one is left nameless — and
    on a large reference the tip labels are most of the tree: in the Greengenes2 backbone
    (about 660k nodes, measured) they are half the nodes and the bulk of 407 MB of Newick,
    held for the length of the run for nothing. It also makes the promise that no
    reference-internal FASTA header can reach a published file structural rather than a
    property of one CASE expression downstream.
    """
    projection = ", ".join(
        "CASE WHEN is_tip THEN NULL ELSE name END AS name" if column == "name" else column
        for column in PHYLOGENY_COLUMNS
    )
    return f"CREATE TABLE {PHYLOGENY_TABLE} AS SELECT {projection} FROM {source}"


def blocked_feature_table_sql(source: str) -> str:
    """Stage the reference's blocked features into `BLOCKED_FEATURE_TABLE` — see that
    constant for why the tree needs them and nothing else here does.

    DISTINCT because this relation is joined to, and a repeat would fan a tip out. The
    route answers one row per blocked feature today; a lookup table that quietly
    multiplies its caller's rows is not a property worth depending on.
    """
    return f"CREATE TABLE {BLOCKED_FEATURE_TABLE} AS SELECT DISTINCT feature_idx FROM {source}"


# The candidate placements a de novo part's ticket streams from the data plane
# (`placement_constants.PLACEMENT_GENOME_CANDIDATE_TABLE`), with their DuckDB types, in
# `PLACEMENT_GENOME_CANDIDATE_COLUMNS` order: the run key, the genome, each candidate
# edge of the reference's tree it was placed on (`edge_num`, the reference tree's
# `edge_id`), what `tree_resolve_placement` reads of the placement, and the run's
# `run_status`. Every candidate goes to `tree_resolve_placement`, which keeps one per
# genome (https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements).
PLACEMENT_CANDIDATE_SCHEMA = {
    "prep_sample_idx": "BIGINT",
    "processing_idx": "BIGINT",
    "genome_idx": "BIGINT",
    "edge_num": "BIGINT",
    "like_weight_ratio": "DOUBLE",
    "distal_length": "DOUBLE",
    "pendant_length": "DOUBLE",
    "run_status": "VARCHAR",
}

# The staged placements of the published-genome candidates: a current run's
# candidates, without the run key and status, named by their placement's `params_hash`.
DENOVO_PLACEMENT_SCHEMA = {
    "prep_sample_idx": "BIGINT",
    "genome_idx": "BIGINT",
    "edge_num": "BIGINT",
    "like_weight_ratio": "DOUBLE",
    "distal_length": "DOUBLE",
    "pendant_length": "DOUBLE",
    "placement_params_hash": "VARCHAR",
}
DENOVO_PLACEMENT_COLUMNS = tuple(DENOVO_PLACEMENT_SCHEMA)


def placement_candidate_arrow_schema():
    """`PLACEMENT_CANDIDATE_SCHEMA` as a `pyarrow.Schema`: what a candidate stream must
    carry, names and types, before it is staged."""
    import pyarrow as pa  # noqa: PLC0415

    arrow = {"BIGINT": pa.int64(), "DOUBLE": pa.float64(), "VARCHAR": pa.string()}
    return pa.schema([(name, arrow[t]) for name, t in PLACEMENT_CANDIDATE_SCHEMA.items()])


# Why a prep_sample's de novo genomes have no placement to read: its run was placed over
# an earlier membership, or its run has not been placed with the current settings at the
# asked cap fraction (its assembly processing has no such placement, or the placement has
# no run of it).
PLACEMENT_GAP_STALE_RUN = "stale_run"
PLACEMENT_GAP_NO_CURRENT_PLACEMENT = "no_current_placement"
DENOVO_PLACEMENT_GAP_SCHEMA = {"prep_sample_idx": "BIGINT", "reason": "VARCHAR"}


def placement_candidate_staging_sql() -> str:
    """Create `PLACEMENT_CANDIDATE_STAGING_TABLE`, empty: `PLACEMENT_CANDIDATE_SCHEMA`
    plus the `placement_params_hash` of the part each row came from."""
    columns = ", ".join(f"{name} {t}" for name, t in PLACEMENT_CANDIDATE_SCHEMA.items())
    return (
        f"CREATE TABLE {PLACEMENT_CANDIDATE_STAGING_TABLE} "
        f"({columns}, placement_params_hash VARCHAR)"
    )


def placement_candidate_insert_sql(source: str) -> str:
    """Append one part's candidate stream `source` to
    `PLACEMENT_CANDIDATE_STAGING_TABLE`, with its placement's `params_hash` bound as
    `$params_hash`."""
    return (
        f"INSERT INTO {PLACEMENT_CANDIDATE_STAGING_TABLE} BY NAME "
        f"SELECT *, $params_hash AS placement_params_hash FROM {source}"
    )


def placement_unknown_run_status_sql() -> str:
    """The `run_status` values of the staged candidates outside
    `PLACEMENT_RUN_STATUS_*`, sorted."""
    known = ", ".join(f"'{s}'" for s in PLACEMENT_RUN_STATUSES)
    return (
        f"SELECT DISTINCT coalesce(run_status, 'NULL') FROM "
        f"{PLACEMENT_CANDIDATE_STAGING_TABLE} "
        f"WHERE run_status IS NULL OR run_status NOT IN ({known}) ORDER BY 1"
    )


def denovo_placement_table_sql() -> str:
    """Stage the current runs' candidates of `PLACEMENT_CANDIDATE_STAGING_TABLE` into
    `DENOVO_PLACEMENT_TABLE`."""
    return (
        f"CREATE TABLE {DENOVO_PLACEMENT_TABLE} AS "
        f"SELECT {', '.join(DENOVO_PLACEMENT_COLUMNS)} FROM {PLACEMENT_CANDIDATE_STAGING_TABLE} "
        f"WHERE run_status = '{PLACEMENT_RUN_STATUS_CURRENT}'"
    )


def denovo_placement_gap_table_sql(no_placement_source: str) -> str:
    """Stage `DENOVO_PLACEMENT_GAP_TABLE` (`DENOVO_PLACEMENT_GAP_SCHEMA`): each
    prep_sample whose run of the placement is stale, as `PLACEMENT_GAP_STALE_RUN`; each
    with no run of it, and each of `no_placement_source` (the prep_samples of a part
    whose assembly processing has no current placement), as
    `PLACEMENT_GAP_NO_CURRENT_PLACEMENT`."""
    return (
        f"CREATE TABLE {DENOVO_PLACEMENT_GAP_TABLE} AS "
        f"SELECT prep_sample_idx, '{PLACEMENT_GAP_STALE_RUN}' AS reason "
        f"FROM {PLACEMENT_CANDIDATE_STAGING_TABLE} "
        f"WHERE run_status = '{PLACEMENT_RUN_STATUS_STALE}' "
        f"UNION ALL BY NAME "
        f"SELECT prep_sample_idx, '{PLACEMENT_GAP_NO_CURRENT_PLACEMENT}' AS reason "
        f"FROM {PLACEMENT_CANDIDATE_STAGING_TABLE} "
        f"WHERE run_status = '{PLACEMENT_RUN_STATUS_UNPLACED}' "
        f"UNION ALL BY NAME "
        f"SELECT prep_sample_idx, '{PLACEMENT_GAP_NO_CURRENT_PLACEMENT}' AS reason "
        f"FROM {no_placement_source}"
    )


def drop_placement_candidate_staging_sql() -> str:
    """Release `PLACEMENT_CANDIDATE_STAGING_TABLE` once both placement tables are
    staged from it."""
    return f"DROP TABLE {PLACEMENT_CANDIDATE_STAGING_TABLE}"


def shear_input_statements(*, denovo: bool) -> tuple[str, ...]:
    """Define the tree with its tips renamed to the handles the table publishes, the
    placements of the published de novo genomes (`denovo`: a combined build, which
    staged `DENOVO_PLACEMENT_TABLE` and `DENOVO_PLACEMENT_GAP_TABLE`), the published de
    novo genomes with no placement, those of them whose prep_sample has a
    placement gap with its reason, and the shear's keep-set: the handles the table
    publishes, except those with no placement.

    **The tree is renamed rather than the shear's output translated afterwards**, which
    is what makes one vocabulary structural: the shear matches by name, so a keep-set of
    published handles and a tree that speaks them cannot disagree about which tip is
    which, and the sheared output needs no second pass to name.

    A tip whose feature has no published genome gets a NULL name, which no handle in the
    keep-set equals, so it is sheared away like any tip outside the keep-set: measured,
    `shear_tree` ignores a NULL-named tip, and `tree_resolve_placement` returns it named
    `''` (`resolved_tree_sql`).
    Keeping its own name instead would put a reference-internal FASTA header into a
    published file, and could collide with a handle.

    **A tip whose feature is BLOCKED gets a NULL name for the same reason**, which is how
    this recipe honors the exclusion contract the phylogeny defers to — see
    `BLOCKED_FEATURE_TABLE`. Naming it, not dropping its row: the count has to stay equal
    to the tree's, since a difference is what reports a tip belonging to two genomes. It
    also means a genome with a second, unblocked tip publishes THAT one rather than being
    refused as ambiguous; a genome left with none is caught by `check_tree_diagnostics`,
    which is the honest outcome — the tree has no position for it that a curator accepts.

    **The membership it renames from is the PUBLISHED one** (`published_membership_sql`),
    not the whole reference's map: joining the map unrestricted fans a tip out once per
    genome the feature belongs to, published or not, so a tip would be refused as ambiguous
    on the strength of a genome this table never mentions.

    **A published de novo genome is inserted where it was placed** (`resolved_tree_sql`),
    named by its handle; every candidate of it goes in, and `tree_resolve_placement`
    keeps one per genome
    (https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements).
    One with no placement (`TreeClearance.denovo_without_placement`) has no
    tip: it is left out of the keep-set and counted, not refused.
    """
    published_names = (
        f"CREATE VIEW {SHEAR_INPUT_RELATION} AS "
        f"SELECT p.node_index, p.parent_index, p.branch_length, p.edge_id, p.is_tip, "
        f"CASE WHEN NOT p.is_tip THEN p.name "
        f"     WHEN b.feature_idx IS NULL THEN pub.feature_id END AS name "
        f"FROM {PHYLOGENY_TABLE} p "
        f"LEFT JOIN ({published_membership_sql()}) pub ON pub.feature_idx = p.feature_idx "
        f"LEFT JOIN {BLOCKED_FEATURE_TABLE} b ON b.feature_idx = p.feature_idx"
    )
    placements = (
        f"CREATE VIEW {PLACEMENT_INPUT_RELATION} AS "
        # miint reads the edge by the name `edge_id`.
        f"SELECT l.feature_id AS fragment_id, p.edge_num AS edge_id, p.like_weight_ratio, "
        f"p.distal_length, p.pendant_length "
        f"FROM {DENOVO_PLACEMENT_TABLE} p JOIN {GENOME_LABEL_TABLE} l USING (genome_idx)"
        if denovo
        else f"CREATE VIEW {PLACEMENT_INPUT_RELATION} AS "
        f"SELECT CAST(NULL AS VARCHAR) AS fragment_id, CAST(NULL AS BIGINT) AS edge_id, "
        f"CAST(NULL AS DOUBLE) AS like_weight_ratio, CAST(NULL AS DOUBLE) AS distal_length, "
        f"CAST(NULL AS DOUBLE) AS pendant_length WHERE false"
    )
    without_placement = (
        f"CREATE VIEW {DENOVO_WITHOUT_PLACEMENT_RELATION} AS "
        f"SELECT l.feature_id AS name FROM {GENOME_LABEL_TABLE} l "
        f"SEMI JOIN {DENOVO_MAP_TABLE} m ON m.genome_id = l.genome_idx "
        f"ANTI JOIN {PLACEMENT_INPUT_RELATION} p ON p.fragment_id = l.feature_id"
        if denovo
        else f"CREATE VIEW {DENOVO_WITHOUT_PLACEMENT_RELATION} AS "
        f"SELECT CAST(NULL AS VARCHAR) AS name WHERE false"
    )
    gap = (
        f"CREATE VIEW {DENOVO_PLACEMENT_GAP_RELATION} AS "
        f"SELECT DISTINCT w.name, g.reason FROM {DENOVO_WITHOUT_PLACEMENT_RELATION} w "
        f"JOIN {GENOME_LABEL_TABLE} l ON l.feature_id = w.name "
        f"JOIN {DENOVO_MAP_TABLE} m ON m.genome_id = l.genome_idx "
        f"JOIN {DENOVO_PLACEMENT_GAP_TABLE} g ON g.prep_sample_idx = m.prep_sample_idx"
        if denovo
        else f"CREATE VIEW {DENOVO_PLACEMENT_GAP_RELATION} AS "
        f"SELECT CAST(NULL AS VARCHAR) AS name, CAST(NULL AS VARCHAR) AS reason WHERE false"
    )
    keep_set = (
        f"CREATE VIEW {SHEAR_KEEP_SET_RELATION} AS "
        f"SELECT feature_id AS name FROM {GENOME_LABEL_TABLE} "
        f"ANTI JOIN {DENOVO_WITHOUT_PLACEMENT_RELATION} u ON u.name = feature_id"
    )
    return (published_names, placements, without_placement, gap, keep_set)


def placement_exists_sql() -> str:
    """Whether `resolved_tree_sql` has any placement row to insert."""
    return f"SELECT EXISTS (SELECT 1 FROM {PLACEMENT_INPUT_RELATION})"


def resolved_tree_sql(*, has_placements: bool) -> str:
    """Define `RESOLVED_TREE_RELATION`, the tree the shear reads. With placement rows
    (`placement_exists_sql`): the renamed tree with each placed genome inserted as a tip
    by `tree_resolve_placement`
    (https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements),
    materialized. A tip that the rename left NULL-named comes back named `''`
    ("Tree tables" under https://the-miint.github.io/duckdb-miint/reading/#newick),
    which the keep-set never holds. With none: a VIEW of the renamed tree, since
    `tree_resolve_placement` raises on an empty placement table (duckdb-miint#539)."""
    columns = ", ".join(TREE_COLUMNS)
    if not has_placements:
        return (
            f"CREATE VIEW {RESOLVED_TREE_RELATION} AS SELECT {columns} FROM {SHEAR_INPUT_RELATION}"
        )
    return (
        f"CREATE TABLE {RESOLVED_TREE_RELATION} AS SELECT {columns} "
        f"FROM tree_resolve_placement('{SHEAR_INPUT_RELATION}', '{PLACEMENT_INPUT_RELATION}')"
    )


def placement_params_hashes_sql() -> str:
    """The distinct `params_hash` of each placement with a row for a published genome,
    sorted so that one build's manifest lists them in one order."""
    return (
        f"SELECT DISTINCT p.placement_params_hash FROM {DENOVO_PLACEMENT_TABLE} p "
        f"SEMI JOIN {GENOME_LABEL_TABLE} l USING (genome_idx) ORDER BY 1"
    )


@dataclass(frozen=True)
class TreeClearance:
    """Evidence that `check_tree_diagnostics` ran and passed, plus the number of tips the
    sheared tree will carry — the published row count less the de novo genomes with no
    placement, so a caller can report the size without counting it again.

    Takes the same role `GateClearance` does: every fault the checks catch produces a
    tree somebody would join to the table anyway.
    """

    tips: int
    # Published de novo genomes with no placement, left out of the tree: their
    # prep_sample has a placement gap (the two counts below), or the placement read has
    # no candidate for them.
    denovo_without_placement: int = 0
    # Of those, the ones whose prep_sample's run was placed over an earlier membership.
    denovo_stale_run: int = 0
    # Of those, the ones whose assembly run has not been placed with the current settings
    # at the asked cap fraction on the reference's active krepp build.
    denovo_no_current_placement: int = 0
    # Whether placement rows were inserted, which makes `RESOLVED_TREE_RELATION` a table.
    has_placements: bool = False

    @property
    def statements(self) -> tuple[str, ...]:
        """The rest of the protocol in order: shear, then release the whole-reference
        tree and the two views over it.

        Iterating this is what keeps the release from being forgotten — the staged tree
        is the largest relation in the recipe and nothing reads it after the shear.
        """
        return (
            sheared_tree_table_sql(clearance=self),
            *drop_phylogeny_statements(resolved_is_table=self.has_placements),
        )


def sheared_tree_table_sql(*, clearance: TreeClearance) -> str:
    """Shear the tree down to the published keep-set, into `TREE_TABLE`.

    `collapse := true` is miint's default and is passed explicitly rather than relied
    on: it removes the single-child ancestors pruning leaves behind and **sums
    their branch lengths onto the surviving edge**, so a tip-to-tip distance in the
    sheared tree is that distance in the whole one.

    `ignore_missing := false` is a backstop, not the guard — `check_tree_diagnostics` has
    already refused a published row the tree has no tip for, and with a count where the
    shear's own error lists every missing name. Left false so a disagreement between what
    was checked and what is sheared fails loudly instead of quietly shearing to a subset.

    **A cleared keep-set of zero tips short-circuits**, the way `ogu_output_table_sql`
    does for an empty analytic and for the same reason: publishing no rows is a legitimate
    result here — every genome dropped by the coverage threshold — and the table written
    beside this is a real, empty file rather than an error. `shear_tree` cannot express it
    (a tree cannot be sheared to nothing, so it raises), so the empty tree is built
    directly. One relation name either way, so the writer cannot tell the difference.

    Materialized, so the whole-reference tree can be dropped before the write. Takes a
    `TreeClearance` for the reason `gated_alignment_table_sql` takes a `GateClearance`.
    """
    if not clearance.tips:
        casts = cast_projection(
            TREE_TABLE, tuple(TREE_SCHEMA.items()), dict.fromkeys(TREE_SCHEMA, "NULL")
        )
        return f"CREATE TABLE {TREE_TABLE} AS SELECT {casts} WHERE false"
    return (
        f"CREATE TABLE {TREE_TABLE} AS SELECT {', '.join(TREE_COLUMNS)} "
        f"FROM shear_tree('{RESOLVED_TREE_RELATION}', '{SHEAR_KEEP_SET_RELATION}', "
        f"collapse := true, ignore_missing := false)"
    )


def tree_diagnostics_sql() -> str:
    """One row for `check_tree_diagnostics`, measured over the two relations the shear
    itself reads rather than over a second copy of their join — so what was checked is
    what gets sheared."""
    return (
        f"WITH tip AS ("
        f"SELECT node_index, name FROM {RESOLVED_TREE_RELATION} WHERE is_tip), "
        # The handles whose tip the rename dropped as blocked. Read off the STAGED tree
        # rather than the view, because the view is where the name was taken away — by
        # the time a row reaches `tip` there is nothing left to say it was ever blocked.
        f"blocked_handle AS ("
        f"SELECT DISTINCT pub.feature_id AS name FROM {PHYLOGENY_TABLE} p "
        f"JOIN ({published_membership_sql()}) pub ON pub.feature_idx = p.feature_idx "
        f"JOIN {BLOCKED_FEATURE_TABLE} b ON b.feature_idx = p.feature_idx "
        f"WHERE p.is_tip), "
        f"per_handle AS ("
        f"SELECT k.name, count(t.node_index) AS tips, "
        f"k.name IN (SELECT name FROM blocked_handle) AS had_blocked_tip "
        f"FROM {SHEAR_KEEP_SET_RELATION} k LEFT JOIN tip t ON t.name = k.name "
        f"GROUP BY k.name) "
        f"SELECT (SELECT count(*) FROM {PHYLOGENY_TABLE}) AS tree_nodes, "
        f"(SELECT count(*) FROM {SHEAR_INPUT_RELATION}) AS shear_nodes, "
        f"(SELECT count(*) FROM {GENOME_LABEL_TABLE}) AS published_rows, "
        f"count(*) FILTER (WHERE tips = 0) AS rows_with_no_tip, "
        f"count(*) FILTER (WHERE tips > 1) AS rows_with_many_tips, "
        f"count(*) FILTER (WHERE tips = 0 AND had_blocked_tip) AS rows_with_blocked_tip, "
        f"min(name) FILTER (WHERE tips = 0) AS untreed_example, "
        f"min(name) FILTER (WHERE tips > 1) AS multi_tip_example, "
        f"min(name) FILTER (WHERE tips = 0 AND had_blocked_tip) AS blocked_tip_example, "
        f"(SELECT count(*) FROM {DENOVO_WITHOUT_PLACEMENT_RELATION}) AS denovo_without_placement, "
        f"(SELECT count(*) FROM {DENOVO_PLACEMENT_GAP_RELATION} "
        f"WHERE reason = '{PLACEMENT_GAP_STALE_RUN}') AS denovo_stale_run, "
        f"(SELECT count(*) FROM {DENOVO_PLACEMENT_GAP_RELATION} "
        f"WHERE reason = '{PLACEMENT_GAP_NO_CURRENT_PLACEMENT}') AS denovo_no_current_placement, "
        f"EXISTS (SELECT 1 FROM {PLACEMENT_INPUT_RELATION}) AS has_placements "
        f"FROM per_handle"
    )


def check_tree_diagnostics(
    *,
    tree_nodes: int,
    shear_nodes: int,
    published_rows: int,
    rows_with_no_tip: int,
    rows_with_many_tips: int,
    rows_with_blocked_tip: int,
    untreed_example: str | None,
    multi_tip_example: str | None,
    blocked_tip_example: str | None,
    denovo_without_placement: int,
    denovo_stale_run: int,
    denovo_no_current_placement: int,
    has_placements: bool,
) -> TreeClearance:
    """Refuse a tree that cannot honestly be published beside this table, and return the
    clearance `sheared_tree_table_sql` requires.

    The shear catches two of these itself, and it is the *message* that differs: its
    errors name our staged relation and, for missing tips, list every name — unusable at
    the size of a real published set. The third it does not catch at all.
    """
    if not tree_nodes:
        raise ValueError(
            "this reference has no phylogeny, so there is no tree to shear. The table "
            "and the taxonomy sidecar do not depend on one — re-run without --tree."
        )
    if shear_nodes != tree_nodes:
        # Renaming tips by genome multiplies a node whose feature belongs to more than
        # one genome, which `feature_genome` allows (identical bytes share one
        # feature_idx, so a plasmid two organisms carry resolves to one feature under
        # both). The shear rejects the result — `Duplicate node_id: N` — so this refusal
        # buys the reason rather than the failure.
        raise ValueError(
            f"the reference's tree has {tree_nodes} nodes but naming its tips by genome "
            f"produces {shear_nodes}, so {shear_nodes - tree_nodes} tip(s) belong to more "
            f"than one genome — a feature two genomes share cannot be one genome-named "
            f"tip. A genome-keyed tree is not publishable for this reference; the table "
            f"and the taxonomy sidecar are unaffected, so re-run without --tree."
        )
    if rows_with_many_tips:
        raise ValueError(
            f"{rows_with_many_tips} published row(s) own more than one tip in this "
            f"reference's tree, {multi_tip_example} among them, so the tree is not "
            f"genome-level for this reference. The shear would keep BOTH tips under the "
            f"one handle, giving a tree with duplicate tip names."
        )
    if rows_with_blocked_tip:
        # Before the untreed refusal below, which counts these rows too: both describe
        # the same genome, and only this one says why the tip went away.
        raise ValueError(
            f"{rows_with_blocked_tip} published row(s) have no tip in this reference's "
            f"tree that a curator accepts, {blocked_tip_example} among them: every tip "
            f"they own is on a blocked feature. The genome still publishes because "
            f"another of its contigs aligned, but its only position in the tree comes "
            f"from sequence the blocklist rejects, so the tree cannot honestly carry it. "
            f"The table and the taxonomy sidecar are unaffected — re-run without --tree."
        )
    if rows_with_no_tip:
        raise ValueError(
            f"{rows_with_no_tip} of {published_rows} published row(s) have no tip in this "
            f"reference's tree, {untreed_example} among them. A tree missing tips the "
            f"table publishes reads as though those rows were left out of the analysis."
        )
    return TreeClearance(
        tips=published_rows - denovo_without_placement,
        denovo_without_placement=denovo_without_placement,
        denovo_stale_run=denovo_stale_run,
        denovo_no_current_placement=denovo_no_current_placement,
        has_placements=has_placements,
    )


@dataclass(frozen=True)
class SequencesClearance:
    """Evidence that `check_sequences_diagnostics` ran and passed, plus the number of
    features the sequences sidecar covers. `sequences_copy_sql` takes one for the reason
    `taxonomy_copy_sql` takes a `TaxonomyClearance`."""

    rows: int


def sequences_diagnostics_sql(
    table: str = LABELED_RELATION,
    table_key: str = "feature_id",
    sequences: str = FEATURE_SEQUENCE_TABLE,
    sequences_key: str = "feature",
) -> str:
    """One row for `check_sequences_diagnostics`, over a table's features (`table_key` in
    `table`) and their sequence rows (`sequences_key` and `sequence` in `sequences`): the
    published table and `FEATURE_SEQUENCE_TABLE` by default, or the same pair under
    internal keys before the table is relabeled."""
    return (
        f"SELECT (SELECT count(DISTINCT {table_key}) FROM {table}) AS features, "
        f"(SELECT count(DISTINCT t.{table_key}) FROM {table} t "
        f"  ANTI JOIN {sequences} s ON s.{sequences_key} = t.{table_key}) "
        f"  AS unsequenced_features, "
        f"(SELECT count(*) FROM (SELECT s.{sequences_key} FROM {sequences} s "
        f"  SEMI JOIN {table} t ON t.{table_key} = s.{sequences_key} "
        f"  GROUP BY s.{sequences_key} HAVING count(*) > 1)) AS repeated_features, "
        f"(SELECT count(DISTINCT s.{sequences_key}) FROM {sequences} s "
        f"  SEMI JOIN {table} t ON t.{table_key} = s.{sequences_key} "
        f"  WHERE s.sequence IS NULL OR s.sequence = '') AS empty_sequences"
    )


def check_sequences_diagnostics(
    *, features: int, unsequenced_features: int, repeated_features: int, empty_sequences: int
) -> SequencesClearance:
    """Refuse a sequences sidecar that does not describe the table beside it: a feature
    with no sequence row, one with two, which a reader joining on the handle would
    double, or one whose row holds no sequence, which would publish a feature with no
    bytes and no md5. Return the clearance `sequences_copy_sql` requires."""
    if unsequenced_features:
        raise ValueError(
            f"{unsequenced_features} of the table's {features} features have no sequence "
            f"row, so the sequences sidecar would not cover the table."
        )
    if repeated_features:
        raise ValueError(
            f"{repeated_features} feature(s) carry more than one sequence row; the "
            f"sequences are read one row per feature."
        )
    if empty_sequences:
        raise ValueError(
            f"{empty_sequences} of the table's {features} features have a sequence row "
            f"with no sequence, so neither the sequence nor its md5 could be published."
        )
    return SequencesClearance(rows=features)
