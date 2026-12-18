"""The relabel to public identifiers.

**A caller that PUBLISHES the table stages two more relations** — the label
relations — and relabels the counts through them, ending at `LABELED_RELATION`
(`LABELED_SCHEMA`): our `*_idx` keys are gone, and the public handles are VARCHAR,
which is what makes the result writable as BIOM at all.
"""

from __future__ import annotations

from dataclasses import dataclass

from .relations import (
    FEATURE_LABEL_TABLE,
    FEATURE_OUTPUT_TABLE,
    GENOME_LABEL_TABLE,
    LABELED_RELATION,
    MAP_TABLE,
    OGU_OUTPUT_TABLE,
    SAMPLE_LABEL_TABLE,
)

# What a PUBLISHED table carries, name -> SQL type. Neither id is one of ours: both
# come from a mint whose job is to hand out a handle that means something outside this
# system — `export_id` per processed sample, `export_feature_id` per row. An `*_idx`
# means nothing out there and is not a handle we promise to keep.
#
# The VARCHAR types are why the relabel cannot be skipped as cosmetic: BIOM
# requires both id columns as VARCHAR while woltka hands back native BIGINTs, so
# the order is relabel-then-write and there is no writable table before the join.
LABELED_SCHEMA = {
    "sample_id": "VARCHAR",
    "feature_id": "VARCHAR",
    "value": "DOUBLE",
}
LABELED_COLUMNS = tuple(LABELED_SCHEMA)


@dataclass(frozen=True)
class RelabelAxis:
    """What a table's rows and columns are keyed by, for the one relabel both kinds of
    table go through: `_labeled_select_sql`, its diagnostics and `labeled_relation_sql`.

    `feature_key` is a row's internal key, and `sample_key` the column(s) naming a
    column: one `prep_sample_idx`, or `(processing_idx, prep_sample_idx)` where a table
    merges runs and the same prep_sample in two runs is two processed samples.
    The nouns and hints are what a refusal says about a row or a column.
    """

    output: str = OGU_OUTPUT_TABLE
    feature_key: str = "genome_idx"
    feature_label: str = GENOME_LABEL_TABLE
    sample_key: tuple[str, ...] = ("prep_sample_idx",)
    sample_label: str = SAMPLE_LABEL_TABLE
    feature_noun: str = "genome"
    unlabeled_feature_hint: str = (
        "The exported-feature mint has to cover every genome the counts mention — mint it "
        "for the genomes the roll-up actually emitted, not for a set resolved before the "
        "coverage filter ran"
    )
    sample_noun: str = "prep_sample"
    unlabeled_sample_hint: str = (
        "The exported-identifier map has to cover the whole cohort the counts were "
        "streamed for — mint it for the same prep_sample list"
    )


# Rows are genomes, columns prep_samples: the OGU table.
GENOME_AXIS = RelabelAxis()

# Rows are features, columns processed samples: a table of the values one or more runs
# stored per (prep_sample, feature).
FEATURE_AXIS = RelabelAxis(
    output=FEATURE_OUTPUT_TABLE,
    feature_key="feature_idx",
    feature_label=FEATURE_LABEL_TABLE,
    sample_key=("processing_idx", "prep_sample_idx"),
    feature_noun="feature",
    unlabeled_feature_hint="The exported-feature mint has to cover every feature the values name",
    sample_noun="processed sample",
    unlabeled_sample_hint="Every processed sample the values name needs its QM",
)

# Rows are reference genomes, columns processed samples: a table of the values one or
# more runs stored per (prep_sample, genome), such as a sylph profile.
STORED_GENOME_AXIS = RelabelAxis(
    output=FEATURE_OUTPUT_TABLE,
    feature_key="genome_idx",
    feature_label=GENOME_LABEL_TABLE,
    sample_key=("processing_idx", "prep_sample_idx"),
    feature_noun="genome",
    unlabeled_feature_hint="The exported-feature mint has to cover every genome the values name",
    sample_noun="processed sample",
    unlabeled_sample_hint="Every processed sample the values name needs its QM",
)


def feature_label_table_sql(source: str, axis: RelabelAxis = GENOME_AXIS) -> str:
    """`<feature key> -> feature_id` from `source`, the exported-feature mint's response
    as the route returns it (`(<feature key>, export_feature_id, …)`).

    The mint returns one row per entity, so no DISTINCT: a repeated key in `source` is a
    fault upstream, and collapsing it could hide two different handles.
    `check_relabel_diagnostics` refuses it instead, by the change in the table's size
    that it causes.

    **The handle is not always an accession**, which is why this reads the minted column
    and not, say, `genome.source_id`: the mint publishes an accession wherever one exists
    and is unique across the published namespace, and a `QF<n>` handle where it is not.
    That uniqueness is a database constraint on the mint, not something a client can
    assert about a map it was handed.
    """
    return (
        f"CREATE TABLE {axis.feature_label} AS "
        f"SELECT {axis.feature_key}, export_feature_id AS feature_id FROM {source}"
    )


def published_membership_sql() -> str:
    """The feature→genome map restricted to the genomes the table PUBLISHED, as a relation
    expression yielding `(feature_idx, genome_idx, feature_id)`.

    **`MAP_TABLE` is the whole reference's map** — one row per `(feature, genome)` pair,
    and `feature_genome` is many-to-many, so a feature two organisms share appears once per
    genome. `GENOME_LABEL_TABLE` holds only the genomes the roll-up emitted. Restricting
    one by the other does two different jobs, which is why it is named here once instead
    of spelled at each site:

    * for the taxonomy sidecar it makes the reduction exactly as wide as the table, and
      cheap — a reference's whole taxonomy is reduced only for the genomes that survived;
    * for the tree it is what stops an UNPUBLISHED co-genome from fanning a tip into two
      nodes. Unrestricted, a feature published under one genome and merely *present* under
      another produces two rows for one tip, which reads as an ambiguity the published
      artifact does not have — and coverage filtering drops some but not all of a shared
      feature's genomes routinely, so that is the common case rather than a corner.
    """
    return (
        f"SELECT m.contig_id AS feature_idx, m.genome_id AS genome_idx, l.feature_id "
        f"FROM {MAP_TABLE} m JOIN {GENOME_LABEL_TABLE} l ON l.genome_idx = m.genome_id"
    )


def sample_label_table_sql(source: str, axis: RelabelAxis = GENOME_AXIS) -> str:
    """`<sample key> -> sample_id` from `source`, the exported-identifier map as the
    mint route returns it (`(<sample key>, export_id, …)`). No DISTINCT, for the reason
    `feature_label_table_sql` gives."""
    return (
        f"CREATE TABLE {axis.sample_label} AS "
        f"SELECT {', '.join(axis.sample_key)}, export_id AS sample_id FROM {source}"
    )


def _labeled_select_sql(axis: RelabelAxis = GENOME_AXIS) -> str:
    """The counts with both labels attached — the one join definition the
    diagnostics measure and the relabel writes, so what was checked is what lands.

    LEFT, not INNER: a count whose feature or sample has no label must survive the
    join as a NULL id for the diagnostics to see and refuse it. An INNER join would
    drop it instead, shortening the published table by exactly the rows a caller had
    no way to notice were missing.
    """
    sample_cols = ", ".join(f"o.{key}" for key in axis.sample_key)
    sample_on = " AND ".join(f"o.{key} = s.{key}" for key in axis.sample_key)
    return (
        f"SELECT {sample_cols}, o.{axis.feature_key}, s.sample_id, g.feature_id, o.value "
        f"FROM {axis.output} o "
        f"LEFT JOIN {axis.feature_label} g ON o.{axis.feature_key} = g.{axis.feature_key} "
        f"LEFT JOIN {axis.sample_label} s ON {sample_on}"
    )


@dataclass(frozen=True)
class LabelClearance:
    """Evidence that `check_relabel_diagnostics` ran and passed, plus the number of
    rows it cleared — which is the row count of the table about to be written, so a
    caller can report the size without counting it again.

    `labeled_relation_sql` takes one of these for the same reason
    `gated_alignment_table_sql` does: every failure the checks catch produces a
    published table that looks right, so the check cannot be optional.
    """

    rows: int


def relabel_diagnostics_sql(axis: RelabelAxis = GENOME_AXIS) -> str:
    """One row for `check_relabel_diagnostics`, over the labeled join.

    The unjoined count comes from a scalar subquery because it is the one number the
    joined relation cannot report: if the join fanned out, its own `count(*)` is
    already the inflated figure.

    `features`/`feature_ids` mirror `samples`/`sample_ids`: the distinct count of the
    internal key against the distinct count of the public handle, which is how a collision
    that merges two features under one handle shows up.
    """
    sample_key = (
        axis.sample_key[0] if len(axis.sample_key) == 1 else f"({', '.join(axis.sample_key)})"
    )
    return (
        f"SELECT (SELECT count(*) FROM {axis.output}) AS output_rows, "
        f"count(*) AS labeled_rows, "
        f"count(*) FILTER (WHERE feature_id IS NULL) AS unlabeled_feature_rows, "
        f"count(*) FILTER (WHERE sample_id IS NULL) AS unlabeled_sample_rows, "
        f"count(DISTINCT {axis.feature_key}) AS features, "
        f"count(DISTINCT feature_id) AS feature_ids, "
        f"count(DISTINCT {sample_key}) AS samples, "
        f"count(DISTINCT sample_id) AS sample_ids "
        f"FROM ({_labeled_select_sql(axis)})"
    )


def check_relabel_diagnostics(
    *,
    output_rows: int,
    labeled_rows: int,
    unlabeled_feature_rows: int,
    unlabeled_sample_rows: int,
    features: int,
    feature_ids: int,
    samples: int,
    sample_ids: int,
    axis: RelabelAxis = GENOME_AXIS,
) -> LabelClearance:
    """Refuse every way the relabel can produce a WRONG published table instead of
    an error, and return the `LabelClearance` `labeled_relation_sql` requires. Takes
    `relabel_diagnostics_sql()`'s row, and the `axis` it was measured on.

    All three faults are silent in the output: an inflated count, a row named by a
    NULL id, or two features merged under one handle. None of them raises anywhere
    downstream, so this is the only place they can be caught.
    """
    if labeled_rows != output_rows:
        # Phrased for either direction, though only one is reachable through the LEFT
        # JOIN above: a label relation with two rows for one key inflates, and nothing
        # drops rows. An INNER JOIN here would make the other direction possible.
        raise ValueError(
            f"the label join changed the table's size: {output_rows} counted rows "
            f"became {labeled_rows}. A label relation holding more than one row for "
            f"one key repeats every count for that key and inflates its value. Each "
            f"label relation holds one row per key by construction, so check whichever "
            f"was staged for a repeated {axis.feature_key} or {' + '.join(axis.sample_key)}."
        )

    # Both unlabeled checks run BEFORE the collision checks below, which compare
    # `count(DISTINCT ...)` of an internal key against its label: NULLs are skipped
    # by that aggregate, so unlabeled rows depress the label count and are
    # indistinguishable from a collision. Reversing the order would report the wrong
    # fault for the commoner mistake.
    if unlabeled_feature_rows:
        raise ValueError(
            f"{unlabeled_feature_rows} of {output_rows} rows name a {axis.feature_noun} "
            f"with no public handle, so the published table would carry a NULL "
            f"feature_id. {axis.unlabeled_feature_hint}."
        )
    if unlabeled_sample_rows:
        raise ValueError(
            f"{unlabeled_sample_rows} of {output_rows} rows name a {axis.sample_noun} "
            f"with no public handle, so the published table would carry a NULL "
            f"sample_id. {axis.unlabeled_sample_hint}."
        )

    if feature_ids < features:
        raise ValueError(
            f"{features} {axis.feature_noun}s in this table share only {feature_ids} "
            f"distinct export_feature_id values, so relabeling merges "
            f"{axis.feature_noun}s that are not the same thing. The published namespace "
            f"is UNIQUE across live rows, so this cannot happen server-side — but the "
            f"check costs one comparison and the failure it guards is invisible: "
            f"upstream documents that a BIOM write SUMS duplicate (feature_id, "
            f"sample_id) pairs, so two would quietly become one row. A handle staged "
            f"from anywhere other than the label source is the thing to suspect."
        )
    if sample_ids < samples:
        raise ValueError(
            f"{samples} {axis.sample_noun}s in this table share only {sample_ids} distinct "
            f"export_ids, so relabeling merges {axis.sample_noun}s. An export_id is "
            f"minted once and cannot repeat, so the labels were staged from something "
            f"other than the exported-identifier mint."
        )

    return LabelClearance(rows=labeled_rows)


def labeled_relation_sql(*, clearance: LabelClearance, axis: RelabelAxis = GENOME_AXIS) -> str:
    """Relabel the counts into `LABELED_RELATION`: `LABELED_COLUMNS` and nothing else.

    The projection is the enforcement. Both `*_idx` columns are joined ON and then
    dropped, so no writer downstream can read one out of this relation even by
    accident — which is the property that keeps our internal identifiers out of a
    file somebody publishes. Every axis writes the same `LABELED_RELATION`, so no
    writer after it depends on the axis.

    **Takes a `LabelClearance`**, so it cannot be reached by accident without having
    run `check_relabel_diagnostics`; see `LabelClearance`.
    """
    return (
        f"CREATE VIEW {LABELED_RELATION} AS "
        f"SELECT {', '.join(LABELED_COLUMNS)} FROM ({_labeled_select_sql(axis)})"
    )
