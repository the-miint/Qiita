"""Behavioral tests for `qiita_common.analytic` against REAL duckdb-miint.

The builders return SQL text and open no connection, so the sibling modules here
assert on strings; the analytic's behavior is pinned in this one and in the
orchestrator's `test_estimate_feature_table.py`. The division: this module owns what
the analytic COMPUTES — including the per-sample coverage scope, which no server-side
caller uses, and the combined table's reconciliation; that one owns how its driver
feeds it.

Every test drives the shared builders end to end — the staging renames, the
lengths roll-up, the survivor set, the pre-woltka join, and `woltka_ogu` itself —
so a change to any link in that chain surfaces here rather than in a caller.

The scopes are not symmetric, and one of the two directions is impossible: pooling
unions every sample's intervals, so pooled breadth is always >= the best single
sample's. A genome can therefore survive pooled while every one of its samples
fails, but never the reverse — which is why the discriminating fixture below is
one-directional.
"""

from __future__ import annotations

import contextlib

import duckdb
import pytest

from qiita_common import analytic as ft
from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql


def _miint_conn() -> duckdb.DuckDBPyConnection:
    """An in-memory connection with miint LOADed from the extension directory the
    conftest stages. LOAD-only, like every service-side connect: the INSTALL happens
    once per session there, not once per test."""
    conn = duckdb.connect(":memory:", config=miint_connect_config())
    conn.execute(miint_load_sql())
    return conn


# ---------------------------------------------------------------------------
# Fixture vocabulary. Contigs are `feature_idx`, genomes `genome_idx`.
#
#   G100: c10 (1000 bp)                      -> survives BOTH scopes (50%)
#   G200: c20 (10000 bp)                     -> the DISCRIMINATOR: two samples
#         cover extending halves, 0.6% each, 1.2% pooled
#   G300: c30 (1000) + c31 (2000, unaligned) -> 20/3000 = 0.67%, drops on FULL
#         length; would survive on aligned-length-only (20/1000 = 2%)
#   G400: c40 (1000) + c41 (1000)            -> one sample covers 300 bp of each,
#         600/2000 = 30% -> multi-contig summing
# ---------------------------------------------------------------------------

_MAP = [(10, 100), (20, 200), (30, 300), (31, 300), (40, 400), (41, 400)]
_LENGTHS = [(10, 1000), (20, 10000), (30, 1000), (31, 2000), (40, 1000), (41, 1000)]
_ALIGNMENT = [
    # (prep_sample_idx, sequence_idx, feature_idx, flags, position, stop_position)
    (1, 1, 10, 0, 0, 500),  # G100, sample 1: 50%
    (1, 2, 20, 0, 0, 60),  # G200, sample 1: 0.6%
    (2, 3, 20, 0, 60, 120),  # G200, sample 2: 0.6% (extends -> 1.2% pooled)
    (1, 4, 30, 0, 0, 20),  # G300, sample 1: 20 bp of 3000
    (1, 5, 40, 0, 0, 300),  # G400, sample 1: 300 of c40
    (1, 6, 41, 0, 0, 300),  # G400, sample 1: 300 of c41 -> 600/2000
]


def _values(rows: list[tuple], columns: str, casts: str) -> str:
    """A VALUES relation with explicit casts — the id columns must reach miint as
    native BIGINT (and `flags` as USMALLINT), never widened by inference.

    An empty `rows` still yields a correctly-TYPED 0-row relation: `VALUES` with no
    tuples is a parse error, so the empty case selects one casted row and filters it
    away. An empty input is a legitimate result in this analytic, so the scaffolding has
    to be able to express it.
    """
    if not rows:
        nulls = ", ".join(cast.replace("?", "NULL") for cast in casts.split(", "))
        return f"SELECT * FROM (SELECT {nulls}) AS t({columns}) WHERE false"
    tuples = ", ".join(f"({casts})" for _ in rows)
    return f"SELECT * FROM (VALUES {tuples}) AS t({columns})"


def _stage(conn, *, alignment, mapping, lengths, threshold, gate=None):
    """Stage the three inputs exactly as a consumer does, through the shared
    builders, from raw VALUES source relations.

    Alignment rows are 6-tuples, or 8-tuples carrying `(cigar, mate_position)` when a
    gate reads them; short rows are padded with NULLs.

    The alignment source is then **narrowed to `gate_alignment_columns(gate)`**, as
    the real DoGet does — a source wide enough to satisfy a SELECT the analytic never
    asked for would hide exactly the projection drift the signed column list exists
    to prevent, so an over-reaching builder fails to bind here instead.
    """
    padded = [tuple(r) + (None,) * (8 - len(r)) for r in alignment]
    conn.execute(
        "CREATE TABLE _align_src AS "
        + _values(
            padded,
            'prep_sample_idx, sequence_idx, feature_idx, flags, "position", stop_position,'
            " cigar, mate_position",
            "?::BIGINT, ?::BIGINT, ?::BIGINT, ?::USMALLINT, ?::BIGINT, ?::BIGINT,"
            " ?::VARCHAR, ?::BIGINT",
        ),
        [x for r in padded for x in r],
    )
    conn.execute(
        f"CREATE VIEW _align_projected AS "
        f"SELECT {', '.join(ft.gate_alignment_columns(gate))} FROM _align_src"
    )
    conn.execute(
        "CREATE TABLE _map_src AS "
        + _values(mapping, "feature_idx, genome_idx", "?::BIGINT, ?::BIGINT"),
        [x for r in mapping for x in r],
    )
    conn.execute(
        "CREATE TABLE _len_src AS "
        + _values(lengths, "feature_idx, sequence_length_bp", "?::BIGINT, ?::BIGINT"),
        [x for r in lengths for x in r],
    )
    if gate is None:
        conn.execute(ft.alignment_table_sql("_align_projected"))
    else:
        if gate.circular:
            # A circular gate reads a length per feature, so the lengths stream is
            # drained into the per-feature table and the roll-up below reads that —
            # exactly what the client-side recipe does when both are wanted.
            conn.execute(ft.feature_lengths_table_sql("_len_src"))
        conn.execute(ft.streamed_alignment_table_sql("_align_projected", gate=gate))
        cursor = conn.execute(ft.gate_diagnostics_sql(gate))
        names = [column[0] for column in cursor.description]
        # By NAME, as both consumers do — a renamed count is a TypeError here rather
        # than one number silently arriving as another's argument.
        clearance = ft.check_gate_diagnostics(
            gate, **dict(zip(names, cursor.fetchone(), strict=True))
        )
        # The clearance carries the rest of the protocol in order — the gate and the
        # release of the streamed copy holding `cigar`.
        for sql, params in clearance.statements:
            conn.execute(sql, params)
    conn.execute(ft.map_table_sql("_map_src"))
    if ft.coverage_filter_applies(threshold):
        # `feature_lengths` is gone by now — the clearance releases it — so the roll-up
        # reads the stream, as it does on every path that has no circular gate.
        conn.execute(ft.genome_lengths_table_sql("_len_src"))


def _ogu_input(
    conn, scope, threshold, *, alignment=_ALIGNMENT, mapping=_MAP, lengths=_LENGTHS, gate=None
) -> bool:
    """Stage the inputs and build woltka's input for `scope` at `threshold`, driving the
    SHARED statement sequence — the same one both consumers run, rather than a third
    hand-written copy of it. Returns whether the input has any rows, the caller's cue to
    run woltka or short-circuit."""
    _stage(
        conn, alignment=alignment, mapping=mapping, lengths=lengths, threshold=threshold, gate=gate
    )
    for sql, parameters in ft.ogu_input_statements(scope=scope, coverage_threshold=threshold):
        conn.execute(sql, parameters)
    return conn.execute(ft.ogu_input_count_sql()).fetchone()[0] > 0


def _table(
    scope, threshold, *, alignment=_ALIGNMENT, mapping=_MAP, lengths=_LENGTHS, gate=None
) -> list[tuple]:
    """Run the whole analytic for `scope` at `threshold` and return the feature
    table, sorted — keyed by our own identifiers, as the server-side consumer leaves
    it."""
    with _miint_conn() as conn:
        populated = _ogu_input(
            conn, scope, threshold, alignment=alignment, mapping=mapping, lengths=lengths, gate=gate
        )
        select = ft.woltka_ogu_select_sql() if populated else ft.empty_ogu_select_sql()
        return conn.execute(f"SELECT * FROM ({select}) ORDER BY 1, 2").fetchall()


def test_pooled_keeps_the_discriminating_genome_for_every_sample():
    """G200 clears 1% only when the two samples' extending intervals are POOLED
    (0.6% + 0.6% -> 1.2%), and pooled scope then keeps it for BOTH samples — even
    though neither sample covers 1% of it alone."""
    assert _table(ft.CoverageScope.POOLED, 0.01) == [
        (1, 100, 1.0),  # 50%, survives either way
        (1, 200, 1.0),  # kept for sample 1 on the COHORT's breadth
        (1, 400, 2.0),  # 30% multi-contig; TWO distinct reads, one per contig
        (2, 200, 1.0),  # kept for sample 2 likewise
    ]


def test_per_sample_drops_the_pair_no_single_sample_covers():
    """The same fixture under per-sample scope: G200 vanishes entirely, because
    0.6% < 1% in each sample separately. This is the one-directional discriminator
    — the rows a stricter scope removes — and it is what the scope is for."""
    assert _table(ft.CoverageScope.PER_SAMPLE, 0.01) == [
        (1, 100, 1.0),
        (1, 400, 2.0),
        # absent: (1, 200) and (2, 200) — each sample covers only 0.6% of G200
    ]


@pytest.mark.parametrize("threshold", [0.005, 0.01, 0.10, 0.30])
def test_the_two_scopes_agree_exactly_on_a_single_sample_cohort(threshold):
    """**The property the whole scope axis rests on.** With one sample in the cohort
    there is nothing to pool, so "breadth over the cohort" and "breadth in this
    sample" are the same question and the two scopes must return byte-identical
    tables — at every threshold.

    Pooled calls miint's `genome_coverage` and per-sample its
    `genome_coverage_per_sample`. Upstream documents that on single-sample input the
    two agree exactly, at
    <https://the-miint.github.io/duckdb-miint/alignment_analysis/#per-sample-genome-coverage>.
    This pins that contract, and the per-sample survivor set's rename of `sample_id`
    back to `prep_sample_idx`, on a fixture that exercises a plain genome (G100), an
    unaligned-contig denominator (G300) and a multi-contig sum (G400) at once.
    Several narrower tests would each catch *some* of that; only this one states the
    general rule.

    Swept across thresholds because a divergence may only be visible where one scope
    lands on the far side of the cut from the other.
    """
    single_sample = [row for row in _ALIGNMENT if row[0] == 1]
    pooled = _table(ft.CoverageScope.POOLED, threshold, alignment=single_sample)
    per_sample = _table(ft.CoverageScope.PER_SAMPLE, threshold, alignment=single_sample)
    assert pooled == per_sample
    assert pooled, "fixture should not be empty at this threshold"


def test_joining_the_wrong_scopes_survivor_set_is_a_bind_error():
    """The scopes' survivor relations are named per scope, so building one and
    joining the other names a relation that does not exist.

    Without that, one direction is silently wrong rather than loud: a per-sample set
    joined on the genome alone fans every alignment row out once per sample the
    genome survived in, inflating its counts. This asserts the mismatch cannot get
    that far.
    """
    with _miint_conn() as conn:
        _stage(conn, alignment=_ALIGNMENT, mapping=_MAP, lengths=_LENGTHS, threshold=0.01)
        conn.execute(ft.coverage_alignments_view_sql())
        conn.execute(ft.survivor_table_sql(ft.CoverageScope.PER_SAMPLE), [0.01])

        with pytest.raises(duckdb.Error, match=ft.survivor_table_name(ft.CoverageScope.POOLED)):
            conn.execute(ft.ogu_input_table_sql(survivor_scope=ft.CoverageScope.POOLED))


@pytest.mark.parametrize("scope", list(ft.CoverageScope))
def test_the_denominator_is_the_full_genome_length_in_both_scopes(scope):
    """G300 is 20 bp over c30 (1000) + c31 (2000, nothing aligned) = 0.67% < 1%, so
    it must be ABSENT. On an aligned-contigs-only denominator it would be 2% and
    survive — its absence is what proves the unaligned contig counts, and the
    per-sample scope must not quietly use a different denominator than pooled.
    """
    assert not [r for r in _table(scope, 0.01) if r[1] == 300]


def test_per_sample_merges_intervals_within_a_contig_not_across_them():
    """A multi-contig genome's covered bases are the sum over its contigs: the
    per-sample macro merges intervals within a sample and, as `genome_coverage` does,
    per contig — its contract at
    <https://the-miint.github.io/duckdb-miint/alignment_analysis/#per-sample-genome-coverage>.
    The threshold here is chosen so the assertion rests on that.

    prep_sample 1 covers [0, 300) on each of two 1000 bp contigs: 600/2000 = **30%**,
    which clears a 20% threshold. Merged across the two contigs as though they shared
    coordinates, the identical spans would give 300/2000 = **15%** — below the
    threshold, so the genome would vanish. Its presence is the assertion.
    """
    rows = _table(
        ft.CoverageScope.PER_SAMPLE,
        0.20,
        alignment=[(1, 1, 40, 0, 0, 300), (1, 2, 41, 0, 0, 300)],
        mapping=[(40, 400), (41, 400)],
        lengths=[(40, 1000), (41, 1000)],
    )
    # Two DISTINCT reads, each wholly within G400, so woltka counts 2.0.
    assert rows == [(1, 400, 2.0)]


@pytest.mark.parametrize("scope", list(ft.CoverageScope))
def test_a_genome_exactly_at_the_threshold_survives(scope):
    """`>=`, not `>`. A genome sitting precisely on the threshold is KEPT — pinned for
    both scopes because each compares a different macro's `proportion_covered`, and
    nothing else would catch the two disagreeing at the boundary.
    """
    # 10 bp covered of a 1000 bp genome = exactly 0.01.
    rows = _table(
        scope,
        0.01,
        alignment=[(1, 1, 10, 0, 0, 10)],
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
    )
    assert rows == [(1, 100, 1.0)]


@pytest.mark.parametrize("scope", list(ft.CoverageScope))
def test_threshold_zero_admits_everything_regardless_of_scope(scope):
    """At 0 there is no survivor set, so the scope cannot matter — every genome with
    any alignment is admitted. G200 and G300, dropped at 1% under both scopes, are
    present here."""
    genomes = {r[1] for r in _table(scope, 0.0)}
    assert genomes == {100, 200, 300, 400}


def test_per_sample_renormalizes_a_multi_mapped_read_onto_that_samples_survivor():
    """The pre-woltka join ordering, under the per-sample scope.

    One read hits a genome that survives for this sample and one that does not.
    Because the non-surviving PAIR leaves woltka's input, the read has a single
    distinct reference left and counts 1.0 — not the 0.5 it would be stranded at if
    the survivor filter ran on woltka's output instead.
    """
    rows = _table(
        ft.CoverageScope.PER_SAMPLE,
        0.01,
        # read 1 -> c10 (G100, 600/1000 = 60%, survives) and c20 (G200, 30/10000 =
        # 0.3%, drops for this sample).
        alignment=[(1, 1, 10, 0, 0, 600), (1, 1, 20, 0, 0, 30)],
        mapping=[(10, 100), (20, 200)],
        lengths=[(10, 1000), (20, 10000)],
    )
    assert rows == [(1, 100, 1.0)]


def test_empty_and_populated_paths_agree_on_column_types():
    """The 0-row short-circuit must match the real path in TYPE, not just in column
    name — a consumer reconciling an empty-cohort export against a populated one
    would otherwise hit a physical type mismatch. `OUTPUT_SCHEMA` declares the
    types; this is what checks the declaration against what woltka actually
    returns.
    """
    with _miint_conn() as conn:
        _stage(conn, alignment=_ALIGNMENT, mapping=_MAP, lengths=_LENGTHS, threshold=0.0)
        conn.execute(ft.ogu_input_table_sql(survivor_scope=None))

        def described(select: str) -> list[tuple[str, str]]:
            return [(r[0], r[1]) for r in conn.execute(f"DESCRIBE {select}").fetchall()]

        real = described(ft.woltka_ogu_select_sql())
        empty = described(ft.empty_ogu_select_sql())

    assert real == empty
    assert real == [(name, sql_type) for name, sql_type in ft.OUTPUT_SCHEMA.items()]


# ---------------------------------------------------------------------------
# The CIGAR identity / query-coverage gate, against real miint
#
# CIGAR vocabulary used below (probed on the mirror build):
#   '150='      identity 1.00, qcov 1.00   — a clean end-to-end hit
#   '75=75X'    identity 0.50, qcov 1.00   — half the columns mismatch
#   '150M'      identity NULL, qcov 1.00   — non-eqx: identity is not derivable
#   '10S140M'   identity NULL, qcov 0.93   — non-eqx AND soft-clipped
# ---------------------------------------------------------------------------

_GATE = ft.AlignmentGate(min_identity=0.9)


def test_the_gate_drops_a_low_identity_alignment():
    """Two reads on one genome, one clean and one at 50% identity. Only the clean read
    is counted — the gate removes the other before woltka ever sees it."""
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        alignment=[
            (1, 1, 10, 0, 0, 150, "150=", None),
            (1, 2, 10, 0, 150, 300, "75=75X", None),
        ],
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
        gate=_GATE,
    )
    assert rows == [(1, 100, 1.0)]


def test_the_gate_filters_coverage_as_well_as_counts():
    """A gated-out alignment must not contribute covered bases either.

    G200's only alignment is a 50%-identity hit spanning 60% of the genome. Ungated
    it clears a 10% breadth threshold; gated there is nothing left to cover with, so
    the genome disappears. If the gate only filtered woltka's input and not the
    coverage view, G200 would survive the threshold and still be counted.
    """
    fixture = dict(
        alignment=[
            (1, 1, 10, 0, 0, 500, "150=", None),  # G100, clean
            (1, 2, 20, 0, 0, 600, "75=75X", None),  # G200, fails the gate
        ],
        mapping=[(10, 100), (20, 200)],
        lengths=[(10, 1000), (20, 1000)],
    )
    ungated = _table(ft.CoverageScope.POOLED, 0.10, **fixture)
    gated = _table(ft.CoverageScope.POOLED, 0.10, **fixture, gate=_GATE)
    assert {r[1] for r in ungated} == {100, 200}
    assert {r[1] for r in gated} == {100}


def test_a_paired_placement_is_kept_or_dropped_as_a_unit():
    """Pooling judges a placement, not a mate. One mate at 1.00 and one at 0.50 pool
    to 0.75 — below a 0.9 gate — so BOTH rows go. Scored per row instead, the clean
    mate would survive and the read would be counted on a half-placement.
    """
    paired = ft.AlignmentGate(min_identity=0.9, paired=True)
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        # One placement of read 1 on feature 10: mates at 100 and 200, coordinates
        # stored in swapped order as a real aligner emits them.
        alignment=[
            (1, 1, 10, 99, 100, 250, "150=", 200),
            (1, 1, 10, 147, 200, 350, "75=75X", 100),
        ],
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
        gate=paired,
    )
    assert rows == []


def test_a_paired_placement_that_pools_above_the_floor_is_kept_whole():
    """The other side of the same rule: two mates that pool to 1.0 both survive, and
    the read is counted once."""
    paired = ft.AlignmentGate(min_identity=0.9, paired=True)
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        alignment=[
            (1, 1, 10, 99, 100, 250, "150=", 200),
            (1, 1, 10, 147, 200, 350, "150=", 100),
        ],
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
        gate=paired,
    )
    # 2.0, not 1.0: woltka counts per SEGMENT, and these flags mark the two rows as
    # first/second in the template. See the `flags` note in docs/duckdb-miint.md.
    assert rows == [(1, 100, 2.0)]


def test_a_reads_distinct_placements_are_judged_separately():
    """`feature_idx` is in the partition key, so a read placed on two features is two
    placements — one may pass and the other fail.

    Pooling by read alone would concatenate all four CIGARs into one score and decide
    both placements together, which is the bug the key exists to prevent: here the
    pooled-by-read identity would be 0.75 and BOTH genomes would vanish.
    """
    paired = ft.AlignmentGate(min_identity=0.9, paired=True)
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        alignment=[
            (1, 1, 10, 99, 100, 250, "150=", 200),  # placement A on feature 10: clean
            (1, 1, 10, 147, 200, 350, "150=", 100),
            (1, 1, 20, 99, 100, 250, "75=75X", 200),  # placement B on feature 20: fails
            (1, 1, 20, 147, 200, 350, "75=75X", 100),
        ],
        mapping=[(10, 100), (20, 200)],
        lengths=[(10, 1000), (20, 1000)],
        gate=paired,
    )
    # Placement A survives alone, so its two segments land wholly on G100 — not
    # split 0.5/0.5 across G100 and G200.
    assert rows == [(1, 100, 2.0)]


def test_an_all_non_eqx_slice_is_refused_rather_than_silently_emptied():
    """Every CIGAR is `150M`, so `cigar_sequence_identity` is NULL throughout and the
    gate would drop every row, returning an empty table that looks like a real
    result. The diagnostics catch it first and say what to do."""
    with pytest.raises(ValueError, match="eqx"):
        _table(
            ft.CoverageScope.POOLED,
            0.0,
            alignment=[(1, 1, 10, 0, 0, 150, "150M", None)],
            mapping=[(10, 100)],
            lengths=[(10, 1000)],
            gate=_GATE,
        )


def test_a_query_coverage_gate_works_on_a_non_eqx_cigar():
    """The refinement that makes the refusal above survivable: coverage is derivable
    from ANY CIGAR. The same `150M` slice an identity gate cannot judge passes a
    coverage gate, and a soft-clipped `10S140M` at 0.93 fails a 0.95 floor.
    """
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        alignment=[
            (1, 1, 10, 0, 0, 150, "150M", None),  # qcov 1.00 -> kept
            (1, 2, 10, 0, 150, 300, "10S140M", None),  # qcov 0.93 -> dropped
        ],
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
        gate=ft.AlignmentGate(min_query_coverage=0.95),
    )
    assert rows == [(1, 100, 1.0)]


def test_a_pair_missing_a_mate_cigar_is_refused_under_the_paired_gate():
    """`string_agg` skips NULLs, so this placement would be scored on its surviving
    mate alone — 1.0 from a half-placement — and silently kept. Refused instead, with
    the unpaired gate offered as the way through."""
    paired = ft.AlignmentGate(min_identity=0.9, paired=True)
    with pytest.raises(ValueError, match="mate"):
        _table(
            ft.CoverageScope.POOLED,
            0.0,
            alignment=[
                (1, 1, 10, 99, 100, 250, "150=", 200),
                (1, 1, 10, 147, 200, 350, None, 100),  # mate row present, no CIGAR
            ],
            mapping=[(10, 100)],
            lengths=[(10, 1000)],
            gate=paired,
        )


def test_cigar_does_not_reach_the_gated_relation():
    """The wide column stops at the gate. Downstream reads `ALIGNMENT_TABLE`, which
    carries exactly `ALIGNMENT_COLUMNS` — so the coverage view and woltka's input
    never pay for it, and the streamed copy that held it is dropped."""
    with _miint_conn() as conn:
        _stage(
            conn,
            alignment=[(1, 1, 10, 0, 0, 150, "150=", None)],
            mapping=[(10, 100)],
            lengths=[(10, 1000)],
            threshold=0.0,
            gate=_GATE,
        )
        columns = [r[0] for r in conn.execute(f"DESCRIBE {ft.ALIGNMENT_TABLE}").fetchall()]
        assert columns == list(ft.ALIGNMENT_COLUMNS)
        assert "cigar" not in columns
        staged = conn.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE table_name = ?",
            [ft.STREAMED_ALIGNMENT_TABLE],
        ).fetchone()[0]
        assert staged == 0, "the streamed copy holding cigar should be dropped"


def test_a_placement_whose_mate_row_is_absent_is_refused():
    """The half of the missing-mate hazard that a NULL-CIGAR check cannot see.

    Here the second mate's row is not in the slice AT ALL — the surviving row still
    claims a mapped mate via `mate_position`, but its partition holds one row, so
    `count(*) = count(cigar)` and the partition looks complete. `string_agg` would
    score that single mate as though it were the whole placement.

    A client streaming arbitrary alignment rows has no protection here: the
    orchestrator's aligner runs under `no_discordant`/`no_mixed`, so it never emits a
    lone mate, but an externally-produced alignment can.
    """
    paired = ft.AlignmentGate(min_identity=0.9, paired=True)
    with pytest.raises(ValueError, match="placement"):
        _table(
            ft.CoverageScope.POOLED,
            0.0,
            alignment=[(1, 1, 10, 99, 100, 250, "150=", 200)],  # mate at 200 never arrives
            mapping=[(10, 100)],
            lengths=[(10, 1000)],
            gate=paired,
        )


def test_an_unpaired_gate_over_paired_data_is_refused():
    """Scoring each mate on its own CIGAR judges a placement's halves independently
    and orphans one when they disagree. The refusal is what makes `paired` safe to get
    wrong: it cannot be silently wrong in the cheap direction."""
    with pytest.raises(ValueError, match="paired"):
        _table(
            ft.CoverageScope.POOLED,
            0.0,
            alignment=[
                (1, 1, 10, 99, 100, 250, "150=", 200),
                (1, 1, 10, 147, 200, 350, "150=", 100),
            ],
            mapping=[(10, 100)],
            lengths=[(10, 1000)],
            gate=ft.AlignmentGate(min_identity=0.9),  # NOT paired
        )


def test_a_paired_gate_over_single_end_data_is_allowed():
    """The asymmetry that makes `paired=True` the safe choice when a caller cannot
    tell: pooling single-end rows is correct, each being its own one-row partition."""
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        alignment=[(1, 1, 10, 0, 0, 150, "150=", None)],  # flags 0: not paired
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
        gate=ft.AlignmentGate(min_identity=0.9, paired=True),
    )
    assert rows == [(1, 100, 1.0)]


def test_a_gated_EMPTY_slice_clears_instead_of_erroring():
    """The paired diagnostics aggregate over placement partitions, and `sum()` over zero
    groups is NULL rather than 0 — so an empty slice would report a NULL `total_rows` and
    silently skip the zero-row early return, reaching the checks with nothing to judge.
    An empty slice is a legitimate result here (a cohort whose reads all failed
    upstream), so it has to clear the gate and produce an empty table.
    """
    assert (
        _table(
            ft.CoverageScope.POOLED,
            0.0,
            alignment=[],
            mapping=[(10, 100)],
            lengths=[(10, 1000)],
            gate=ft.AlignmentGate(min_identity=0.9, paired=True),
        )
        == []
    )


def test_the_analytic_releases_the_relations_it_finishes_with():
    """The memory claim, checked rather than asserted in prose: after woltka's input is
    built, the alignment slice and the coverage machinery are gone — and after the counts
    are materialized, so is woltka's input. On a large cohort these are the biggest
    relations in the pipeline, and they would otherwise live until the connection closes.
    """
    scope = ft.CoverageScope.POOLED
    with _miint_conn() as conn:
        populated = _ogu_input(conn, scope, 0.01)
        surviving = {r[0] for r in conn.execute("SHOW TABLES").fetchall()}
        assert ft.OGU_INPUT_TABLE in surviving
        assert not surviving & {
            ft.ALIGNMENT_TABLE,
            ft.COVERAGE_ALIGNMENTS_VIEW,
            ft.survivor_table_name(scope),
        }

        conn.execute(ft.ogu_output_table_sql(populated=populated))
        conn.execute(ft.drop_ogu_input_table_sql())
        after = {r[0] for r in conn.execute("SHOW TABLES").fetchall()}
    assert ft.OGU_OUTPUT_TABLE in after
    assert ft.OGU_INPUT_TABLE not in after


def test_a_paired_gate_with_both_thresholds_scores_the_pooled_cigar():
    """The minimap2-shaped configuration — pooled, identity AND coverage — which no
    other test exercises. The mates pool to identity 1.0 and coverage 0.93, so a 0.95
    coverage floor drops the whole placement even though its identity is perfect.
    """
    rows = _table(
        ft.CoverageScope.POOLED,
        0.0,
        alignment=[
            (1, 1, 10, 99, 100, 250, "150=", 200),
            (1, 1, 10, 147, 200, 350, "10S140M", 100),
        ],
        mapping=[(10, 100)],
        lengths=[(10, 1000)],
        gate=ft.AlignmentGate(min_identity=0.5, min_query_coverage=0.95, paired=True),
    )
    assert rows == []


# ---------------------------------------------------------------------------
# The circular gate, against real miint
#
# The fixture is one 30 kb contig (feature 10, genome 100) and a 6 kb read the
# linearization cut in two: `3000=3000S` ending where the contig does, `3000H3000=`
# starting at its origin. Each record explains half the read; together they explain all
# of it. `_INTERIOR_READ` is the same read placed away from the origin, in one record.
# ---------------------------------------------------------------------------

_CIRCULAR_LENGTHS = [(10, 30_000)]
_CIRCULAR_MAP = [(10, 100)]
_JUNCTION_READ = [
    (1, 1, 10, 0, 27_000, 30_000, "3000=3000S", None),
    (1, 1, 10, 2048, 0, 3_000, "3000H3000=", None),
]
_INTERIOR_READ = [(1, 2, 10, 0, 10_000, 16_000, "6000=", None)]


def _gated_reads(alignment, *, gate) -> list[tuple]:
    """The `(sequence_idx, position)` the gate left in `ALIGNMENT_TABLE`."""
    with _miint_conn() as conn:
        _stage(
            conn,
            alignment=alignment,
            mapping=_CIRCULAR_MAP,
            lengths=_CIRCULAR_LENGTHS,
            threshold=0.0,
            gate=gate,
        )
        return conn.execute(
            f"SELECT sequence_idx, position FROM {ft.ALIGNMENT_TABLE} ORDER BY 1, 2"
        ).fetchall()


def test_the_circular_gate_keeps_the_split_read_a_per_record_gate_drops():
    """The whole point of the mode, on one fixture: at the same 0.90 coverage floor, the
    per-record gate discards both halves of the junction read — each explains 0.5 of it —
    while the circular gate keeps both, because the read is fully explained by the
    reference it came from. The interior read survives either way."""
    per_record = ft.AlignmentGate(min_query_coverage=0.90, paired=True)
    circular = ft.AlignmentGate(circular=True, circular_min_identity=None)
    reads = _JUNCTION_READ + _INTERIOR_READ

    assert _gated_reads(reads, gate=per_record) == [(2, 10_000)]
    assert _gated_reads(reads, gate=circular) == [(1, 0), (1, 27_000), (2, 10_000)]


def test_the_circular_gate_keeps_or_drops_a_read_whole():
    """It judges the read, so every record of a cleared group survives and none of a
    failing one does. Half a junction read is not a placement, and leaving one fragment
    behind would count the read on evidence the gate rejected."""
    half = [_JUNCTION_READ[0]]  # one 3 kb record of the 6 kb read: coverage 0.5
    assert (
        _gated_reads(half, gate=ft.AlignmentGate(circular=True, circular_min_identity=None)) == []
    )


def test_the_circular_gate_scores_identity_pooled_over_the_records():
    """One mismatch in 6000 aligned columns clears 0.95 and even 0.999; a record scored
    on its own would put the mismatch in a 3000-column denominator. The threshold is a
    parameter, so this asserts the number that is actually compared, not just a side."""
    with_mismatch = [
        _JUNCTION_READ[0],
        (1, 1, 10, 2048, 0, 3_000, "3000H2999=1X", None),
    ]
    kept = ft.AlignmentGate(circular=True, circular_min_identity=0.999)
    dropped = ft.AlignmentGate(circular=True, circular_min_identity=0.9999)
    assert _gated_reads(with_mismatch, gate=kept) == [(1, 0), (1, 27_000)]
    assert _gated_reads(with_mismatch, gate=dropped) == []


def test_the_circular_gate_drops_fragments_on_opposite_strands():
    """Same coverage, same identity, not a wrap: an inverted repeat or a chimera the
    aligner split. `NOT mixed_strand` is what separates them, and it is not a threshold
    a caller can lower."""
    inverted = [_JUNCTION_READ[0], (1, 1, 10, 2064, 0, 3_000, "3000=3000S", None)]
    assert _gated_reads(inverted, gate=ft.AlignmentGate(circular=True)) == []


def test_a_read_whose_records_disagree_about_the_cigar_encoding_is_refused():
    """The diagnostic has to ask the question the gate asks. Pooled identity is NULL when
    a read's records mix `M` with `=`/`X`, so that read is dropped WHOLE — including the
    record that did score. Counted per record, three of these four rows are scorable and
    nothing refuses; counted per read, one group has no identity and this raises.
    """
    mixed = [
        (1, 1, 10, 0, 27_000, 30_000, "3000=3000S", None),
        (1, 1, 10, 2048, 0, 3_000, "3000H3000=", None),
        (1, 2, 10, 0, 20_000, 23_000, "3000=3000S", None),  # scorable on its own
        (1, 2, 10, 2048, 10_000, 13_000, "3000H3000M", None),  # legacy M poisons the read
    ]
    with pytest.raises(ValueError, match="poolable sequence identity"):
        _gated_reads(mixed, gate=ft.AlignmentGate(circular=True))

    # Without the identity term there is nothing to be unscorable about, and both reads
    # are judged on coverage and strand alone.
    no_identity = ft.AlignmentGate(circular=True, circular_min_identity=None)
    assert _gated_reads(mixed, gate=no_identity) == [
        (1, 0),
        (1, 27_000),
        (2, 10_000),
        (2, 20_000),
    ]


def test_the_circular_diagnostics_count_reads_not_records():
    """The count the refusal above reads. One read scorable, one not — as READS; the
    per-record count would say 3 of 4 rows can be scored and clear the slice."""
    mixed = [
        (1, 1, 10, 0, 27_000, 30_000, "3000=3000S", None),
        (1, 1, 10, 2048, 0, 3_000, "3000H3000=", None),
        (1, 2, 10, 0, 20_000, 23_000, "3000=3000S", None),
        (1, 2, 10, 2048, 10_000, 13_000, "3000H3000M", None),
    ]
    gate = ft.AlignmentGate(circular=True)
    with _miint_conn() as conn:
        conn.execute(
            "CREATE TABLE _src AS "
            + _values(
                mixed,
                'prep_sample_idx, sequence_idx, feature_idx, flags, "position",'
                " stop_position, cigar, mate_position",
                "?::BIGINT, ?::BIGINT, ?::BIGINT, ?::USMALLINT, ?::BIGINT, ?::BIGINT,"
                " ?::VARCHAR, ?::BIGINT",
            ),
            [x for r in mixed for x in r],
        )
        conn.execute(ft.streamed_alignment_table_sql("_src", gate=gate))
        cursor = conn.execute(ft.gate_diagnostics_sql(gate))
        row = dict(zip([c[0] for c in cursor.description], cursor.fetchone(), strict=True))
    assert row["total_rows"] == 4
    assert row["unscorable_groups"] == 1
    # The per-record figure is not what this axis asks, so it is not reported at all.
    assert row["scorable_rows"] is None


def test_a_circular_gate_scores_a_secondary_on_its_own_cigar():
    """`circular_query_coverage` never sees a secondary record, so the circular gate
    judges it on the CIGAR axis instead of refusing the slice. A secondary is how a read
    says it also placed elsewhere, which is what woltka splits a count across.

    Both directions, on one fixture: the full-length secondary clears the same
    thresholds on its own span and is kept; the clipped one explains a third of its read
    and is dropped. Neither outcome is reachable through the pooled arm — the macro
    emits no group for either.

    Sequences 3 and 4 are secondary-ONLY groups, which is what makes this test cover the
    diagnostics' `poolable > 0` filter as well: without it their pooled identity is NULL,
    they count as unscorable groups, and the slice is refused before any of the above."""
    full_length = (1, 3, 10, 256, 20_000, 26_000, "6000=", None)
    clipped = (1, 4, 10, 256, 40_000, 42_000, "2000=4000S", None)
    assert _gated_reads(
        _INTERIOR_READ + [full_length, clipped], gate=ft.AlignmentGate(circular=True)
    ) == [(2, 10_000), (3, 20_000)]


def test_a_clearing_secondary_on_its_primarys_contig_is_kept_exactly_once():
    """The case both arms could claim: a secondary sharing `(read, is_read1, reference)`
    with a cleared primary, which also clears on its own CIGAR. Arm 1 would take it for
    its primary's clearance and arm 2 for its own score, so the arms have to partition
    the slice rather than merely both be correct. List equality, so a duplicate fails —
    a read counted twice reaches coverage and woltka as two placements."""
    same_key_and_clears = (1, 2, 10, 256, 20_000, 26_000, "6000=", None)
    assert _gated_reads(
        _INTERIOR_READ + [same_key_and_clears], gate=ft.AlignmentGate(circular=True)
    ) == [(2, 10_000), (2, 20_000)]


def test_a_secondary_that_is_also_unmapped_is_refused_not_scored():
    """`SCORABLE_SECONDARY_ROW` promises a row the CIGAR axis can judge, and an unmapped
    record is not one whatever its secondary bit says — there is no aligned span. The
    fatal class wins, so the slice is refused rather than the row silently dropped."""
    secondary_and_unmapped = (1, 3, 10, 0x104, None, None, "6000=", None)
    with pytest.raises(ValueError, match="neither axis"):
        _gated_reads(
            _INTERIOR_READ + [secondary_and_unmapped], gate=ft.AlignmentGate(circular=True)
        )


def test_a_secondary_does_not_ride_in_on_its_primarys_clearance():
    """The pooled arm keys on `(read, is_read1, reference)`, which a secondary placed
    elsewhere on the SAME contig shares with its primary — a tandem repeat, a collapsed
    element. Without an explicit exclusion it would be kept because its primary cleared,
    never having been scored at all. Here the primary clears and the secondary's own
    CIGAR explains a third of the read, so only the primary survives."""
    same_read_same_contig = (1, 2, 10, 256, 30_000, 32_000, "2000=4000S", None)
    assert _gated_reads(
        _INTERIOR_READ + [same_read_same_contig], gate=ft.AlignmentGate(circular=True)
    ) == [(2, 10_000)]


def test_a_circular_gate_over_paired_data_is_refused():
    """Mates are different molecules and the macro keeps them apart, so a circular gate
    judges a placement's halves independently — the same orphaning the paired gate
    exists to prevent. The refusal names the axis to use instead."""
    with pytest.raises(ValueError, match="paired"):
        _gated_reads(
            [
                (1, 1, 10, 99, 100, 250, "150=", 200),
                (1, 1, 10, 147, 200, 350, "150=", 100),
            ],
            gate=ft.AlignmentGate(circular=True),
        )


def test_an_all_non_eqx_slice_is_refused_under_the_circular_gate_too():
    """Pooled identity is NULL on a legacy-`M` CIGAR and `NULL >= threshold` drops the
    row, so an identity term over such a slice would empty the table and look like a
    result. Dropping the term is the documented way to gate that data on coverage."""
    legacy = [
        (1, 1, 10, 0, 27_000, 30_000, "3000M3000S", None),
        (1, 1, 10, 2048, 0, 3_000, "3000H3000M", None),
    ]
    with pytest.raises(ValueError, match="eqx|identity"):
        _gated_reads(legacy, gate=ft.AlignmentGate(circular=True))
    assert _gated_reads(
        legacy, gate=ft.AlignmentGate(circular=True, circular_min_identity=None)
    ) == [
        (1, 0),
        (1, 27_000),
    ]


def test_the_circular_gate_releases_every_relation_it_staged():
    """The two rename views and the per-feature lengths are the circular gate's own, and
    the clearance is what lets go of them — on a client the lengths are a whole
    reference's worth of rows held for one gate."""
    with _miint_conn() as conn:
        _stage(
            conn,
            alignment=_JUNCTION_READ,
            mapping=_CIRCULAR_MAP,
            lengths=_CIRCULAR_LENGTHS,
            threshold=0.0,
            gate=ft.AlignmentGate(circular=True),
        )
        live = {
            name
            for (name,) in conn.execute(
                "SELECT table_name FROM duckdb_tables() "
                "UNION ALL SELECT view_name FROM duckdb_views()"
            ).fetchall()
        }
        for relation in (
            ft.CIRCULAR_ALIGNMENTS_VIEW,
            ft.FEATURE_TOPOLOGY_VIEW,
            ft.FEATURE_LENGTHS_TABLE,
            ft.STREAMED_ALIGNMENT_TABLE,
        ):
            assert relation not in live, relation


# ---------------------------------------------------------------------------
# The relabel to public identifiers, against real miint
#
# BOTH label relations come from a mint: one handle per published sample, one per
# published genome. Neither is derived from the genome map — the map is the roll-up
# key, and what a row is NAMED is a question only the mint can answer.
# ---------------------------------------------------------------------------

# The exported-feature mint's answer per genome. Accessions here because that is the
# usual case — the mint publishes a genome's real accession wherever it is unique
# across the published namespace, and a `QF<n>` handle only where it is not.
_FEATURE_HANDLES = {
    100: "GCF_000000100",
    200: "GCF_000000200",
    300: "GCF_000000300",
    400: "GCF_000000400",
    500: "GCF_000000500",
}
# The exported-identifier mint's answer for the two samples the alignment fixture uses.
_HANDLES = [(1, "QM1"), (2, "QM2")]


def _feature_handles(mapping, handles=None) -> list[tuple]:
    """The exported-feature mint's response for the genomes in `mapping`, one row per
    genome. A genome absent from `handles` is dropped, which is how a test stages a
    mint that does not cover every genome the counts mention."""
    resolved = _FEATURE_HANDLES if handles is None else handles
    genomes = sorted({g for _, g in mapping} & set(resolved))
    return [(g, resolved[g]) for g in genomes]


def _stage_labels(conn, *, feature_handles, handles) -> None:
    """Stage both label relations from the two mint responses a client holds."""
    conn.execute(
        "CREATE TABLE _exported_feature_src AS "
        + _values(feature_handles, "genome_idx, export_feature_id", "?::BIGINT, ?::VARCHAR"),
        [x for r in feature_handles for x in r],
    )
    conn.execute(
        "CREATE TABLE _mint_src AS "
        + _values(handles, "prep_sample_idx, export_id", "?::BIGINT, ?::VARCHAR"),
        [x for r in handles for x in r],
    )
    conn.execute(ft.feature_label_table_sql("_exported_feature_src"))
    conn.execute(ft.sample_label_table_sql("_mint_src"))


def _relabel(conn) -> ft.LabelClearance:
    """Drive the relabel protocol: diagnose, check, then write the public table.

    The diagnostics row is passed BY NAME — the query's column names are the check's
    parameter names, so a rename on either side fails loudly instead of silently
    shifting one count into another's argument.
    """
    cursor = conn.execute(ft.relabel_diagnostics_sql())
    names = [d[0] for d in cursor.description]
    clearance = ft.check_relabel_diagnostics(**dict(zip(names, cursor.fetchone(), strict=True)))
    conn.execute(ft.labeled_relation_sql(clearance=clearance))
    return clearance


def _public_table(
    scope,
    threshold,
    *,
    alignment=_ALIGNMENT,
    mapping=_MAP,
    lengths=_LENGTHS,
    gate=None,
    feature_handles=None,
    handles=_HANDLES,
) -> list[tuple]:
    """Run the analytic AND the relabel, returning the PUBLIC table, sorted. Mirrors
    the client-side consumer's call order precisely.

    `feature_handles` defaults to a mint response covering every genome in `mapping`,
    which is what the client achieves by minting FROM the roll-up's own output; a test
    that wants the two to DISAGREE passes it explicitly.
    """
    with _miint_conn() as conn:
        populated = _ogu_input(
            conn, scope, threshold, alignment=alignment, mapping=mapping, lengths=lengths, gate=gate
        )
        conn.execute(ft.ogu_output_table_sql(populated=populated))
        _stage_labels(
            conn,
            feature_handles=(
                _feature_handles(mapping) if feature_handles is None else feature_handles
            ),
            handles=handles,
        )
        _relabel(conn)
        return conn.execute(f"SELECT * FROM {ft.LABELED_RELATION} ORDER BY 1, 2").fetchall()


def test_the_public_table_carries_handles_instead_of_our_identifiers():
    """Every row the analytic emits pooled at 1% (G300 alone fails the threshold),
    named the way a published artifact must name them."""
    assert _public_table(ft.CoverageScope.POOLED, 0.01) == [
        ("QM1", "GCF_000000100", 1.0),
        ("QM1", "GCF_000000200", 1.0),
        ("QM1", "GCF_000000400", 2.0),
        ("QM2", "GCF_000000200", 1.0),
    ]


def test_no_internal_identifier_survives_into_the_public_table():
    """Asserted on the relation's own schema, not on the SQL: this is the property
    that keeps `prep_sample_idx` and `genome_idx` out of a file somebody publishes,
    and the writers downstream inherit it from this table alone.
    """
    with _miint_conn() as conn:
        populated = _ogu_input(conn, ft.CoverageScope.POOLED, 0.01)
        conn.execute(ft.ogu_output_table_sql(populated=populated))
        _stage_labels(conn, feature_handles=_feature_handles(_MAP), handles=_HANDLES)
        _relabel(conn)
        described = conn.execute(f"DESCRIBE {ft.LABELED_RELATION}").fetchall()

    assert [(r[0], r[1]) for r in described] == list(ft.LABELED_SCHEMA.items())
    assert not [name for name, *_ in described if "idx" in name]


def test_a_multi_contig_genome_is_not_multiplied_by_the_relabel():
    """G400 has two contigs, so it appears twice in the roll-up KEY. The label relation
    is per-genome, so nothing can repeat its counts — this pins that the two shapes
    still meet correctly. Its value is 2.0 from two reads; the failure mode is two rows
    of 2.0, or a 4.0, both of which read as a real number.
    """
    rows = _public_table(ft.CoverageScope.POOLED, 0.2)
    assert rows == [
        ("QM1", "GCF_000000100", 1.0),
        ("QM1", "GCF_000000400", 2.0),
    ]


def test_an_emitted_handle_collision_is_refused():
    """Two genomes sharing one handle relabel to one row of the published table, and a
    BIOM write SUMS the pair without comment.

    The mint's published namespace is UNIQUE across live rows, so this is no longer a
    state the server can produce — a genome whose accession is taken gets a `QF<n>`
    instead. The check stays as a backstop against a label relation staged from
    anywhere else, because the failure it catches is invisible in the output.
    """
    colliding = dict(_FEATURE_HANDLES) | {400: _FEATURE_HANDLES[100]}
    with pytest.raises(ValueError, match="export_feature_id"):
        _public_table(
            ft.CoverageScope.POOLED, 0.2, feature_handles=_feature_handles(_MAP, colliding)
        )


def test_a_collision_between_genomes_the_threshold_DROPPED_is_not_refused():
    """The assertion is over the genomes this table actually emits, not over the whole
    reference. G300 fails the 1% threshold, so its `source_id` colliding with G100's
    cannot merge anything — refusing it would fail a build whose output is correct.
    """
    colliding = dict(_FEATURE_HANDLES) | {300: _FEATURE_HANDLES[100]}
    assert _public_table(
        ft.CoverageScope.POOLED, 0.01, feature_handles=_feature_handles(_MAP, colliding)
    ) == [
        ("QM1", "GCF_000000100", 1.0),
        ("QM1", "GCF_000000200", 1.0),
        ("QM1", "GCF_000000400", 2.0),
        ("QM2", "GCF_000000200", 1.0),
    ]


def test_a_genome_with_no_public_handle_is_refused():
    """Staged from a mint response that omits G400.

    The client mints FROM the roll-up's own output, so this should be unreachable
    there; it is the backstop for a mint resolved against some other genome set — the
    alternative being a published row whose feature_id is NULL.
    """
    partial = {k: v for k, v in _FEATURE_HANDLES.items() if k != 400}
    with pytest.raises(ValueError, match="genome"):
        _public_table(ft.CoverageScope.POOLED, 0.2, feature_handles=_feature_handles(_MAP, partial))


def test_a_sample_with_no_public_handle_is_refused():
    """The reachable half of the pair: the mint is a separate route taking its own
    cohort, so a caller can mint for fewer samples than they streamed."""
    with pytest.raises(ValueError, match="sample"):
        _public_table(ft.CoverageScope.POOLED, 0.01, handles=[(1, "QM1")])


def test_a_repeated_handle_is_refused_rather_than_inflating_a_count():
    """Two rows for one sample multiply that sample's every count. The mint cannot
    answer twice for a sample, so this catches a map that did not come from it.
    """
    with pytest.raises(ValueError, match="changed the table's size"):
        _public_table(ft.CoverageScope.POOLED, 0.01, handles=[(1, "QM1"), (1, "QM1"), (2, "QM2")])


def test_an_empty_cohort_relabels_to_the_same_columns_and_types():
    """Nothing survives a 100% threshold, so the counts come from the 0-row
    short-circuit — and must still land in the public table with the same schema a
    populated cohort produces. This is the path a caller exercises least.
    """
    with _miint_conn() as conn:
        populated = _ogu_input(conn, ft.CoverageScope.POOLED, 1.0)
        assert not populated
        conn.execute(ft.ogu_output_table_sql(populated=populated))
        _stage_labels(conn, feature_handles=_feature_handles(_MAP), handles=_HANDLES)
        clearance = _relabel(conn)
        described = [
            (r[0], r[1]) for r in conn.execute(f"DESCRIBE {ft.LABELED_RELATION}").fetchall()
        ]
        rows = conn.execute(f"SELECT count(*) FROM {ft.LABELED_RELATION}").fetchone()[0]

    assert clearance.rows == 0
    assert rows == 0
    assert described == list(ft.LABELED_SCHEMA.items())


# ---------------------------------------------------------------------------
# The sheared tree, against real miint
#
# The tree fixture is genome-level, as a publishable one must be: one tip per
# published genome, with G300's contig present but unpublished (it fails the 1%
# threshold) so the NULL-name path is exercised, and `inner1` collapsible so a
# surviving branch length is a SUM rather than a copy.
#
#   (((c10:0.2, c30:0.5)inner1:0.1, c20:0.3)inner2:0.05, c40:0.4);
#
# Shearing to {G100, G200, G400} drops c30, leaving inner1 with one child — so
# c10's branch becomes 0.2 + 0.1.
# ---------------------------------------------------------------------------

_TREE = "(((c10:0.2,c30:0.5)inner1:0.1,c20:0.3)inner2:0.05,c40:0.4);"
_TIP_FEATURES = [("c10", 10), ("c20", 20), ("c30", 30), ("c40", 40)]


def _published_handles(conn) -> list[tuple]:
    """The exported-feature mint's response for the genomes the roll-up EMITTED, which is
    what the client mints from — not every genome in the map. G300 fails the 1% threshold
    and so is not published, and must not be in the keep-set either."""
    rows = conn.execute(
        f"SELECT DISTINCT genome_idx FROM {ft.OGU_OUTPUT_TABLE} ORDER BY genome_idx"
    ).fetchall()
    return [(genome_idx, _FEATURE_HANDLES[genome_idx]) for (genome_idx,) in rows]


def _stage_phylogeny(
    conn, tmp_path, *, newick=_TREE, tip_features=_TIP_FEATURES, blocked=()
) -> None:
    """Stage a tree in the lake's shape: `read_newick` plus `is_tip`, with `feature_idx`
    resolved from the tip's name by a LEFT JOIN — which is how ingest writes it, so an
    unmatched tip keeps its row with a NULL `feature_idx`.

    `blocked` is the reference's curated blocklist, staged alongside because the shear
    reads both — usually empty, which is the state a reference with no exclusions is in.
    """
    conn.execute("CREATE TABLE _exclusion (feature_idx BIGINT)")
    for feature_idx in blocked:
        conn.execute("INSERT INTO _exclusion VALUES (?)", [feature_idx])
    conn.execute(ft.blocked_feature_table_sql("_exclusion"))
    path = tmp_path / "reference.nwk"
    path.write_text(newick + "\n")
    conn.execute(
        "CREATE TABLE _tip_feature AS "
        + _values(tip_features, "name, feature_idx", "?::VARCHAR, ?::BIGINT"),
        [x for r in tip_features for x in r],
    )
    conn.execute(
        f"CREATE TABLE _phylo_src AS "
        f"SELECT n.node_index, n.parent_index, n.name, n.branch_length, n.edge_id, "
        f"n.is_tip, f.feature_idx "
        f"FROM read_newick('{path}') n LEFT JOIN _tip_feature f ON f.name = n.name"
    )
    conn.execute(ft.phylogeny_table_sql("_phylo_src"))


def _shear(conn, *, denovo: bool = False, mag_placement: str | None = None) -> ft.TreeClearance:
    """Drive the shear protocol as the client does: define the shear's inputs, insert
    the placements, diagnose, check, then run what the clearance carries."""
    for sql in ft.shear_input_statements(denovo=denovo, mag_placement=mag_placement):
        conn.execute(sql)
    (has_placements,) = conn.execute(ft.placement_exists_sql()).fetchone()
    conn.execute(ft.resolved_tree_sql(has_placements=has_placements))
    cursor = conn.execute(ft.tree_diagnostics_sql())
    names = [d[0] for d in cursor.description]
    clearance = ft.check_tree_diagnostics(**dict(zip(names, cursor.fetchone(), strict=True)))
    for sql in clearance.statements:
        conn.execute(sql)
    return clearance


@contextlib.contextmanager
def _labeled(*, mapping=_MAP, lengths=_LENGTHS, threshold=0.01):
    """A connection carrying everything the shear needs: the roll-up done, the labels
    minted from its own output, and the relabel run — the client's order exactly."""
    with _miint_conn() as conn:
        populated = _ogu_input(
            conn, ft.CoverageScope.POOLED, threshold, mapping=mapping, lengths=lengths
        )
        conn.execute(ft.ogu_output_table_sql(populated=populated))
        _stage_labels(conn, feature_handles=_published_handles(conn), handles=_HANDLES)
        _relabel(conn)
        yield conn


def _sheared(conn) -> list[tuple]:
    return conn.execute(f"SELECT * FROM {ft.TREE_TABLE} ORDER BY node_index").fetchall()


def test_the_sheared_tree_sums_the_branch_length_of_a_collapsed_ancestor(tmp_path):
    """The property that makes a sheared tree usable: `inner1` loses c30 and so has one
    child, collapse removes it, and c10's surviving branch is 0.2 + 0.1 — the whole tree's
    distance, not the pruned one's. A float sum, hence approximately."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        clearance = _shear(conn)
        rows = _sheared(conn)

    assert clearance.tips == 3
    by_name = {name: branch for _, name, branch, *_ in rows}
    assert by_name["GCF_000000100"] == pytest.approx(0.3)
    assert by_name["GCF_000000200"] == pytest.approx(0.3)
    assert by_name["GCF_000000400"] == pytest.approx(0.4)
    # inner2 survives (it keeps two children) and the root is renamed to nothing by the
    # shear; neither is a tip.
    assert sum(1 for row in rows if row[5]) == 3


def _stage_denovo(conn, edge: dict[str, int], placements: list[tuple]) -> None:
    """Published de novo genomes QF900-QF904 and their map: QF900, QF901 and QF904 from
    prep_sample 1, QF902 from prep_sample 2 (its run is stale), QF903 from prep_sample 3
    (its assembly has no current placement). `placements` are `(genome_idx, kind,
    edge name, like_weight_ratio, on_consensus_edge, params_hash)` rows of prep_sample 1,
    staged as the route serves them."""
    conn.execute(
        f"INSERT INTO {ft.GENOME_LABEL_TABLE} (genome_idx, feature_id) "
        f"VALUES (900, 'QF900'), (901, 'QF901'), (902, 'QF902'), (903, 'QF903'), "
        f"(904, 'QF904')"
    )
    conn.execute(
        f"CREATE TABLE {ft.DENOVO_MAP_TABLE} AS SELECT * FROM (VALUES "
        f"(1::BIGINT, 9000::BIGINT, 900::BIGINT), (1, 9010, 901), (2, 9020, 902), "
        f"(3, 9030, 903), (1, 9040, 904)) t(prep_sample_idx, contig_id, genome_id)"
    )
    conn.execute(
        "CREATE TABLE _placement_src (prep_sample_idx BIGINT, genome_idx BIGINT, kind VARCHAR,"
        " edge_num BIGINT, like_weight_ratio DOUBLE, distal_length DOUBLE,"
        " pendant_length DOUBLE, on_consensus_edge BOOLEAN, placement_params_hash VARCHAR)"
    )
    for genome, kind, edge_name, lwr, consensus, params_hash in placements:
        conn.execute(
            "INSERT INTO _placement_src VALUES (1, ?, ?, ?, ?, 0.05, 0.01, ?, ?)",
            [genome, kind, edge[edge_name], lwr, consensus, params_hash],
        )
    conn.execute(ft.denovo_placement_table_sql("_placement_src"))
    conn.execute(
        "CREATE TABLE _gap_src AS SELECT * FROM (VALUES "
        f"(2::BIGINT, '{ft.PLACEMENT_GAP_STALE_RUN}'), "
        f"(3, '{ft.PLACEMENT_GAP_NO_CURRENT_PLACEMENT}')) t(prep_sample_idx, reason)"
    )
    conn.execute(ft.denovo_placement_gap_table_sql("_gap_src"))


def _edges(conn) -> dict[str, int]:
    conn.execute(f"UPDATE {ft.PHYLOGENY_TABLE} SET edge_id = node_index")
    return dict(
        conn.execute(
            f"SELECT f.name, n.edge_id FROM {ft.PHYLOGENY_TABLE} n "
            f"JOIN _tip_feature f USING (feature_idx)"
        ).fetchall()
    )


def test_a_placed_de_novo_genome_is_a_tip_and_the_others_are_counted(tmp_path):
    """Under `consensus`: QF900 is inserted on its consensus candidate (c10's edge),
    not on c20's; QF901 has no candidate, QF904 none on its consensus edge, QF902's run
    is stale and QF903's assembly has no current placement, so the four are left out and
    counted, two of them by reason. The placed tip and the node it splits c10's edge at
    carry no `edge_id`; c10 keeps its own, and its branch is cut at `distal_length`
    (https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements).
    """
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        edge = _edges(conn)
        _stage_denovo(
            conn,
            edge,
            [
                (900, "MAG", "c10", 0.4, True, "h1"),
                (900, "MAG", "c20", 0.6, False, "h1"),
                (904, "MAG", "c20", 0.9, False, "h2"),
            ],
        )
        clearance = _shear(conn, denovo=True, mag_placement=ft.MAG_PLACEMENT_CONSENSUS)
        rows = _sheared(conn)
        (hashes,) = zip(*conn.execute(ft.placement_params_hashes_sql()).fetchall(), strict=True)

    assert (
        clearance.tips,
        clearance.denovo_without_placement,
        clearance.denovo_stale_run,
        clearance.denovo_no_current_placement,
        clearance.has_placements,
    ) == (4, 4, 1, 1, True)
    tips = {
        name: (branch, edge_id, parent)
        for _, name, branch, edge_id, parent, is_tip in rows
        if is_tip
    }
    assert set(tips) == {"GCF_000000100", "GCF_000000200", "GCF_000000400", "QF900"}
    assert tips["QF900"][1] is None
    assert tips["QF900"][0] == pytest.approx(0.01)
    # QF900 and c10 share the node that split c10's edge; c10 keeps its edge_id and the
    # distal part of its branch.
    assert tips["QF900"][2] == tips["GCF_000000100"][2]
    assert tips["GCF_000000100"][1] == edge["c10"]
    assert tips["GCF_000000100"][0] == pytest.approx(0.05)
    # Each placement with a row for a published genome, whichever rows the rule kept.
    assert hashes == ("h1", "h2")


@pytest.mark.parametrize(
    ("rule", "expected"),
    [
        (ft.MAG_PLACEMENT_CONSENSUS, {("QF900", "c10"), ("QF905", "c10"), ("QF905", "c40")}),
        (
            ft.MAG_PLACEMENT_NJOINED,
            {
                ("QF900", "c10"),
                ("QF900", "c20"),
                ("QF904", "c20"),
                ("QF905", "c10"),
                ("QF905", "c40"),
            },
        ),
        (
            ft.MAG_PLACEMENT_CONSENSUS_ELSE_NJOINED,
            {("QF900", "c10"), ("QF904", "c20"), ("QF905", "c10"), ("QF905", "c40")},
        ),
    ],
)
def test_the_mag_placement_rule_picks_the_candidates_a_tree_inserts(tmp_path, rule, expected):
    """QF900 is a MAG with a consensus candidate (c10) and another (c20); QF904 a MAG
    with no consensus candidate; QF905 an LCG, whose candidates every rule passes on."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        edge = _edges(conn)
        conn.execute(
            f"INSERT INTO {ft.GENOME_LABEL_TABLE} (genome_idx, feature_id) VALUES (905, 'QF905')"
        )
        _stage_denovo(
            conn,
            edge,
            [
                (900, "MAG", "c10", 0.4, True, "h1"),
                (900, "MAG", "c20", 0.6, False, "h1"),
                (904, "MAG", "c20", 0.9, False, "h1"),
                (905, "LCG", "c10", 0.3, False, "h1"),
                (905, "LCG", "c40", 0.7, False, "h1"),
            ],
        )
        conn.execute(f"INSERT INTO {ft.DENOVO_MAP_TABLE} VALUES (1, 9050, 905)")
        for sql in ft.shear_input_statements(denovo=True, mag_placement=rule):
            conn.execute(sql)
        by_edge = {v: k for k, v in edge.items()}
        got = {
            (name, by_edge[edge_id])
            for name, edge_id in conn.execute(
                f"SELECT fragment_id, edge_id FROM {ft.PLACEMENT_INPUT_RELATION}"
            ).fetchall()
        }
    assert got == expected


def test_tree_resolve_placement_refuses_an_empty_placement_table(tmp_path):
    """Why `resolved_tree_sql` shears the renamed tree itself when nothing was placed
    (duckdb-miint#539)."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        for sql in ft.shear_input_statements(denovo=False):
            conn.execute(sql)
        with pytest.raises(duckdb.InvalidInputException, match="is empty"):
            conn.execute(
                f"SELECT * FROM tree_resolve_placement("
                f"'{ft.SHEAR_INPUT_RELATION}', '{ft.PLACEMENT_INPUT_RELATION}')"
            ).fetchall()


def test_an_unpublished_tip_is_sheared_away_rather_than_published_by_its_own_name(tmp_path):
    """c30's genome fails the coverage threshold, so it has no handle. Its tip must
    vanish, and its reference-internal name `c30` must not reach the artifact."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        _shear(conn)
        rows = _sheared(conn)

    names = {name for _, name, *_ in rows}
    assert "c30" not in names
    assert {name for _, name, _, _, _, is_tip in rows if is_tip} == {
        "GCF_000000100",
        "GCF_000000200",
        "GCF_000000400",
    }


def test_the_shear_releases_the_whole_reference_tree(tmp_path):
    """It is the largest relation in the recipe, and the write is still to come."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        _shear(conn)
        live = {
            name for (name,) in conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()
        }
        views = {
            name for (name,) in conn.execute("SELECT view_name FROM duckdb_views()").fetchall()
        }

    assert ft.TREE_TABLE in live
    assert ft.PHYLOGENY_TABLE not in live
    assert not {ft.SHEAR_INPUT_RELATION, ft.SHEAR_KEEP_SET_RELATION} & views


def test_a_genome_owning_two_tips_is_refused_by_its_handle(tmp_path):
    """A contig-level tree for a multi-contig genome. The shear would accept it and keep
    both tips under one handle — a tree with duplicate tip names."""
    tree = "((c40:0.2,c41:0.3)G400:0.1,(c10:0.4,c20:0.5)inner:0.2);"
    tips = [("c10", 10), ("c20", 20), ("c40", 40), ("c41", 41)]
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path, newick=tree, tip_features=tips)
        with pytest.raises(ValueError, match="GCF_000000400"):
            _shear(conn)


def test_a_genome_whose_ONLY_tip_is_blocked_is_refused_by_its_handle(tmp_path):
    """The curator blocked c40, the one tip G400 has. G400 still publishes — c41 aligned
    and nothing blocked it — so the table is fine and only the tree is not: its single
    position for that organism comes from sequence the blocklist rejects."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path, blocked=[40])
        with pytest.raises(ValueError, match="GCF_000000400") as excinfo:
            _shear(conn)
    assert "blocked" in str(excinfo.value)


def test_a_genome_keeps_its_UNBLOCKED_tip_when_a_sibling_contig_is_blocked(tmp_path):
    """The case the blocklist actually exists for, and the reason a blocked tip is unnamed
    rather than merely counted: G400 has a tip per contig, and blocking c40 leaves exactly
    one — so the tree publishes c41's position instead of being refused as ambiguous."""
    tree = "((c40:0.2,c41:0.3)G400:0.1,(c10:0.4,c20:0.5)inner:0.2);"
    tips = [("c10", 10), ("c20", 20), ("c40", 40), ("c41", 41)]
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path, newick=tree, tip_features=tips, blocked=[40])
        clearance = _shear(conn)
        rows = _sheared(conn)

    assert clearance.tips == 3
    # c41's own branch, not c40's and not a sum: G400's surviving tip is a sibling of the
    # blocked one, so nothing collapsed onto it.
    by_name = {name: branch for _, name, branch, *_ in rows if name}
    assert by_name["GCF_000000400"] == pytest.approx(0.3 + 0.1)


def test_a_published_row_with_no_tip_in_the_tree_is_refused(tmp_path):
    """A tree that covers only some of what the table publishes reads as though the rest
    were left out of the analysis."""
    tree = "((c10:0.2,c30:0.5)inner1:0.1,c40:0.4);"
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path, newick=tree)
        with pytest.raises(ValueError, match="GCF_000000200"):
            _shear(conn)


def test_a_tip_shared_by_two_published_genomes_is_refused(tmp_path):
    """`feature_genome` is many-to-many — identical bytes are one
    `feature_idx`, so a plasmid two organisms carry belongs to both — and renaming such a
    tip by genome duplicates the node. The shear's own error names a node id; this names
    the reason."""
    shared = [*_MAP, (10, 200)]
    with _labeled(mapping=shared) as conn:
        _stage_phylogeny(conn, tmp_path)
        with pytest.raises(ValueError, match="more than one genome"):
            _shear(conn)


def test_a_reference_with_no_phylogeny_is_refused(tmp_path):
    """An absent tree is an EMPTY stream, not an error, so the recipe has to notice. The
    shear's own message would name our staged relation instead."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path, tip_features=[])
        conn.execute(f"DELETE FROM {ft.PHYLOGENY_TABLE}")
        with pytest.raises(ValueError, match="no phylogeny"):
            _shear(conn)


def test_the_written_tree_carries_only_published_names_and_no_identifier_of_ours(tmp_path):
    """Asserted on the FILE, which is what somebody publishes: every tip label is one of
    the table's own `feature_id`s, and no column is one of ours."""
    with _labeled() as conn:
        _stage_phylogeny(conn, tmp_path)
        clearance = _shear(conn)
        conn.execute("SET preserve_insertion_order=false")
        conn.execute(ft.tree_copy_sql(tmp_path / "t.tree.parquet", clearance=clearance))
        published = {
            name
            for (name,) in conn.execute(
                f"SELECT feature_id FROM {ft.GENOME_LABEL_TABLE}"
            ).fetchall()
        }
        written = duckdb.connect(":memory:")
        columns = [
            row[0]
            for row in written.execute(
                f"DESCRIBE SELECT * FROM '{tmp_path}/t.tree.parquet'"
            ).fetchall()
        ]
        tips = {
            name
            for (name,) in written.execute(
                f"SELECT name FROM '{tmp_path}/t.tree.parquet' WHERE is_tip"
            ).fetchall()
        }
        written.close()

    assert columns == list(ft.TREE_COLUMNS)
    assert not [name for name in columns if "idx" in name]
    assert tips == published


def test_the_rollup_report_counts_a_shared_features_alignment_row_once():
    """The map holds one row per `(feature, genome)` pair and a feature may belong to
    several genomes, so the diagnostics' join fans a shared feature's alignment row out
    once per genome. Counting the joined rows inflates only the denominator — the share
    the caller is shown then reads lower than the truth."""
    shared_map = [*_MAP, (10, 500)]
    unmapped_row = (1, 7, 77, 0, 0, 100)
    alignment = [*_ALIGNMENT, unmapped_row]
    with _miint_conn() as conn:
        _stage(conn, alignment=alignment, mapping=shared_map, lengths=_LENGTHS, threshold=0.01)
        cursor = conn.execute(ft.rollup_coverage_diagnostics_sql())
        names = [d[0] for d in cursor.description]
        coverage = ft.RollupCoverage(**dict(zip(names, cursor.fetchone(), strict=True)))

    assert coverage.alignment_rows == len(alignment)
    assert coverage.unmapped_rows == 1
    assert coverage.unmapped_features == 1
    assert "1 of 7" in ft.rollup_coverage_warning(coverage)


def test_a_tip_shared_with_an_UNPUBLISHED_genome_still_shears_cleanly(tmp_path):
    """The other half of the shared-feature case, and the one that reads as ambiguous
    without being so. Contig 40 belongs to G400 (published) and to G500, which also owns a
    1 Mb contig nothing aligned to and so fails the coverage threshold. The tip must simply
    be named G400's handle: the map is the whole reference's, but only PUBLISHED membership
    may rename a tip.

    Coverage filtering dropping some but not all of a shared feature's genomes is the
    ordinary case, so this is the axis that matters — and it is the one the fan-out bug
    broke, refusing the build over a genome the table never mentions.
    """
    shared_with_unpublished = [*_MAP, (40, 500), (99, 500)]
    lengths = [*_LENGTHS, (99, 1_000_000)]
    with _labeled(mapping=shared_with_unpublished, lengths=lengths) as conn:
        published = {
            name
            for (name,) in conn.execute(
                f"SELECT feature_id FROM {ft.GENOME_LABEL_TABLE}"
            ).fetchall()
        }
        _stage_phylogeny(conn, tmp_path)
        clearance = _shear(conn)
        rows = _sheared(conn)

    assert "GCF_000000500" not in published, "G500 must be unpublished for this to test anything"
    assert clearance.tips == 3
    assert {name for _, name, _, _, _, is_tip in rows if is_tip} == published


# ---------------------------------------------------------------------------
# The combined (inverted open reference) table: two arms, one woltka pass.
#
# The fixture is built so that every rule the reconciliation depends on has a
# fixture element only IT explains, and c50 carries three of them at once — it is
# a reference sequence AND a contig both samples assembled, which is the whole
# reason `feature_idx` being content-addressed is a hazard here.
#
#   reference   R100: c10          R200: c20          R300: c50
#   de novo     Q900 (sample 1): c50, c51             Q901 (sample 2): c50, c52
#
# All five contigs are 1000 bp, so a genome's denominator is a count of contigs
# and every proportion below is readable without arithmetic.
# ---------------------------------------------------------------------------

_R_MAP = [(10, 100), (20, 200), (50, 300)]
_R_LENGTHS = [(10, 1000), (20, 1000), (50, 1000)]

# (prep_sample_idx, feature_idx, genome_idx) — scoped to ONE assembly run.
_D_MAP = [(1, 50, 900), (1, 51, 900), (2, 50, 901), (2, 52, 901)]
# The same map with no genome for c50 in prep_sample 1, so its read on c50 has no de
# novo placement to win with.
_D_MAP_WITHOUT_1_C50 = [row for row in _D_MAP if row[:2] != (1, 50)]
# One stream per cohort sample, as the assembly read-back is scoped. c50 is in both.
_D_LENGTHS = {1: [(50, 1000), (51, 1000)], 2: [(50, 1000), (52, 1000)]}

# (prep_sample_idx, genome_idx, completeness, contamination) — keyed by the pair, since
# `bin_id` is unique only within a prep_sample. Both genomes clear the DEFAULT bounds,
# so every combined test below runs through the real gate at the real thresholds and
# would notice one that started excluding a genome it should not.
_D_QUALITY = [(1, 900, 95.0, 1.0), (2, 901, 90.0, 2.0)]

_R_ALIGNMENT = [
    # (prep_sample_idx, sequence_idx, feature_idx, flags, position, stop_position)
    (1, 1, 10, 0, 0, 500),  # R100, only the reference arm places it
    (1, 2, 20, 0, 0, 500),  # R200, the remainder case
    (1, 3, 50, 0, 0, 500),  # R300 — superseded: read 3 is placed de novo too
    (2, 4, 10, 0, 0, 500),  # R100 again, from the other sample
]
_D_ALIGNMENT = [
    (1, 3, 50, 0, 0, 500),  # Q900, and the read that supersedes its reference row
    (1, 5, 51, 0, 0, 500),  # Q900's second contig
    (2, 6, 50, 0, 0, 500),  # Q901 — the SAME contig as read 3, in the other sample
]


def _stage_combined(
    conn,
    *,
    threshold,
    denovo_map=_D_MAP,
    denovo_lengths=None,
    denovo_alignment=None,
    quality=None,
    min_completeness=ft.DEFAULT_MIN_COMPLETENESS,
    max_contamination=ft.DEFAULT_MAX_CONTAMINATION,
):
    """Stage both arms through the shared builders, in the order both drivers use.

    Deliberately not a branch inside `_stage`: the reference-only path is what that
    helper pins, and threading a second arm through it would let a change to the
    combined path alter what every reference-only test above exercises.
    """
    denovo_lengths = _D_LENGTHS if denovo_lengths is None else denovo_lengths
    quality = _D_QUALITY if quality is None else quality
    conn.execute(
        "CREATE TABLE _r_map AS "
        + _values(_R_MAP, "feature_idx, genome_idx", "?::BIGINT, ?::BIGINT"),
        [x for r in _R_MAP for x in r],
    )
    conn.execute(
        "CREATE TABLE _d_map AS "
        + _values(
            denovo_map,
            "prep_sample_idx, feature_idx, genome_idx",
            "?::BIGINT, ?::BIGINT, ?::BIGINT",
        ),
        [x for r in denovo_map for x in r],
    )
    conn.execute(
        "CREATE TABLE _r_len AS "
        + _values(_R_LENGTHS, "feature_idx, sequence_length_bp", "?::BIGINT, ?::BIGINT"),
        [x for r in _R_LENGTHS for x in r],
    )
    conn.execute(
        "CREATE TABLE _d_quality AS "
        + _values(
            quality,
            "prep_sample_idx, genome_idx, completeness, contamination",
            "?::BIGINT, ?::BIGINT, ?::DOUBLE, ?::DOUBLE",
        ),
        [x for r in quality for x in r],
    )
    conn.execute(ft.map_table_sql("_r_map"))
    # The scores, then the map gated on them — one sequence, in the order the drivers
    # use it. The reference arm is not gated: a reference genome has no CheckM score.
    for sql, parameters in ft.denovo_map_statements(
        map_source="_d_map",
        quality_source="_d_quality",
        min_completeness=min_completeness,
        max_contamination=max_contamination,
    ):
        conn.execute(sql, parameters)

    if ft.coverage_filter_applies(threshold):
        conn.execute(ft.genome_lengths_table_sql("_r_len"))
        conn.execute(ft.denovo_contig_lengths_table_sql())
        # One INSERT per cohort sample, which is what the per-run assembly DoGet
        # forces and what the dedupe in the roll-up exists to survive.
        for sample, rows in sorted(denovo_lengths.items()):
            conn.execute(
                f"CREATE OR REPLACE TABLE _d_len_{sample} AS "
                + _values(rows, "feature_idx, sequence_length_bp", "?::BIGINT, ?::BIGINT"),
                [x for r in rows for x in r],
            )
            conn.execute(ft.denovo_contig_lengths_insert_sql(f"_d_len_{sample}"))
        conn.execute(ft.denovo_genome_lengths_insert_sql())

    denovo_rows = _D_ALIGNMENT if denovo_alignment is None else denovo_alignment
    for name, rows in (("_r_align", _R_ALIGNMENT), ("_d_align", denovo_rows)):
        conn.execute(
            f"CREATE TABLE {name} AS "
            + _values(
                rows,
                'prep_sample_idx, sequence_idx, feature_idx, flags, "position", stop_position',
                "?::BIGINT, ?::BIGINT, ?::BIGINT, ?::USMALLINT, ?::BIGINT, ?::BIGINT",
            ),
            [x for r in rows for x in r],
        )
    conn.execute(ft.alignment_table_sql("_r_align"))
    for sql in ft.denovo_alignment_statements("_d_align"):
        conn.execute(sql)


def _combined_table(
    scope=ft.CoverageScope.POOLED,
    threshold=0.01,
    *,
    denovo_map=_D_MAP,
    denovo_lengths=None,
    denovo_alignment=None,
    quality=None,
    min_completeness=ft.DEFAULT_MIN_COMPLETENESS,
    max_contamination=ft.DEFAULT_MAX_CONTAMINATION,
) -> list[tuple]:
    """The whole combined analytic, sorted. Same shape as `_table`, one arm wider."""
    with _miint_conn() as conn:
        _stage_combined(
            conn,
            threshold=threshold,
            denovo_map=denovo_map,
            denovo_lengths=denovo_lengths,
            denovo_alignment=denovo_alignment,
            quality=quality,
            min_completeness=min_completeness,
            max_contamination=max_contamination,
        )
        for sql, parameters in ft.ogu_input_statements(
            scope=scope, coverage_threshold=threshold, combined=True
        ):
            conn.execute(sql, parameters)
        populated = conn.execute(ft.ogu_input_count_sql()).fetchone()[0] > 0
        select = ft.woltka_ogu_select_sql() if populated else ft.empty_ogu_select_sql()
        return conn.execute(f"SELECT * FROM ({select}) ORDER BY 1, 2").fetchall()


def _reference_only_table(threshold=0.01) -> list[tuple]:
    """The same reference arm with no de novo arm at all — the control every
    assertion about the combined table is read against."""
    return _table(
        ft.CoverageScope.POOLED,
        threshold,
        alignment=_R_ALIGNMENT,
        mapping=_R_MAP,
        lengths=_R_LENGTHS,
    )


def test_combined_table_places_each_read_on_exactly_one_arm():
    """The whole reconciliation in one assertion, and every row of it is a rule:

    * read 3 is placed by BOTH arms and lands only on the de novo side (Q900),
      contributing 1.0 there and nothing to R300 — precedence;
    * read 2 is placed only by the reference arm and stays there — the remainder;
    * reads 3 and 6 are on the SAME contig c50 in different samples, and each is
      whole against its own sample's genome rather than split across both;
    * R300 is gone: c50 was its only aligned contig and precedence took its only
      read, so a genome that survives the reference-only control drops out here.
    """
    assert _combined_table() == [
        (1, 100, 1.0),  # read 1
        (1, 200, 1.0),  # read 2 — the remainder
        (1, 900, 2.0),  # reads 3 and 5, both whole
        (2, 100, 1.0),  # read 4
        (2, 901, 1.0),  # read 6, whole against ITS sample's genome
    ]


def test_the_reference_only_control_keeps_the_genome_the_combined_table_drops():
    """R300 clears the threshold on the same cohort when there is no de novo arm to
    take its read. Without this the row missing above is not evidence of precedence
    — it is indistinguishable from a fixture that never covered R300."""
    assert _reference_only_table() == [
        (1, 100, 1.0),
        (1, 200, 1.0),
        (1, 300, 1.0),  # read 3, which the combined table gives to Q900 instead
        (2, 100, 1.0),
    ]


@pytest.mark.parametrize("denovo_map", [_D_MAP, _D_MAP_WITHOUT_1_C50])
def test_no_read_is_lost_by_the_reconciliation(denovo_map):
    """Conservation: every read that reached either arm is still counted, so the
    table's values sum to the number of distinct reads staged.

    Only the losing direction — a read counted twice cannot show up here, because
    woltka normalizes a read across the genomes it sees and 0.5 + 0.5 is also 1.0.
    Precedence's failure to the OTHER side is what
    `test_combined_table_places_each_read_on_exactly_one_arm` reads.

    The second parameter is the case that makes this discriminate at all: with no
    genome for c50 in sample 1, a DELETE that superseded on the raw de novo slice
    rather than through the map would take read 3's reference placement away without
    giving it a de novo one, and the sum would come back 5.
    """
    staged = {row[1] for row in _R_ALIGNMENT} | {row[1] for row in _D_ALIGNMENT}
    table = _combined_table(denovo_map=denovo_map)
    assert sum(value for _, _, value in table) == pytest.approx(len(staged))


def test_a_contig_two_samples_assembled_is_not_credited_across_them():
    """c50 is one content-addressed `feature_idx` under Q900 and Q901, so the de novo
    map holds two rows for it. Joined on the contig alone both match every read on
    c50, and woltka splits each across the two genomes — 0.5 to the sample that did
    not produce the read. The join carries `prep_sample_idx` for exactly this.

    Asserted as whole numbers rather than a shape, because the failure is a plausible
    half rather than an error.
    """
    values = {(sample, genome): value for sample, genome, value in _combined_table()}
    assert values[(1, 900)] == 2.0
    assert values[(2, 901)] == 1.0
    assert (1, 901) not in values and (2, 900) not in values


def test_a_contig_two_samples_assembled_is_counted_once_in_each_denominator():
    """c50 arrives on both samples' length streams, so the roll-up sees it twice.
    Deduplicated, Q901 is 2000 bp and its one 500 bp read is 25% of it; summed raw it
    is 3000 bp and the same read is 16.7%, so a threshold between the two is what
    tells the fix from a coincidence.

    Q900 is the control: at 33% undeduplicated it clears 20% either way, so a failure
    here is specifically the denominator and not the threshold.
    """
    assert _combined_table(threshold=0.20) == [
        (1, 100, 1.0),
        (1, 200, 1.0),
        (1, 900, 2.0),
        (2, 100, 1.0),
        (2, 901, 1.0),  # 500/2000 = 25% — present only if c50 was counted once
    ]


# c50 as the whole of each prep_sample's genome (an LCG in both), with the two
# prep_samples covering different spans of it: 20% by prep_sample 1, a disjoint 50% by
# prep_sample 2, 70% together.
_SHARED_LCG = {
    "denovo_map": [(1, 50, 900), (2, 50, 901)],
    "denovo_lengths": {1: [(50, 1000)], 2: [(50, 1000)]},
    "denovo_alignment": [
        (1, 3, 50, 0, 0, 200),  # prep_sample 1, [0, 200)
        (2, 6, 50, 0, 500, 1000),  # prep_sample 2, [500, 1000)
    ],
}


def test_pooled_breadth_of_a_shared_contig_counts_every_prep_samples_reads():
    """Pooled is breadth over every prep_sample's intervals, for a qiita genome as for
    a reference one. Together the prep_samples cover 70% of c50, so both genomes clear
    30% — Q900 on prep_sample 2's reads, since prep_sample 1 alone covers 20%. A
    coverage map joined on the prep_sample as well would drop Q900.

    prep_sample 1's read is then counted on Q900 and nowhere else, and prep_sample 2's
    on Q901: clearing the threshold on another prep_sample's reads does not move any
    read.
    """
    assert _combined_table(threshold=0.30, **_SHARED_LCG) == [
        (1, 100, 1.0),
        (1, 200, 1.0),
        (1, 900, 1.0),  # Q900 kept on the cohort's 70%
        (2, 100, 1.0),
        (2, 901, 1.0),
    ]


def test_per_sample_breadth_of_a_shared_contig_counts_only_that_prep_samples_reads():
    """The same fixture per-sample: Q900 is judged on prep_sample 1's 20% alone and
    drops.

    The macro also scores (prep_sample 2, Q900) at 50% and keeps that pair. No read of
    prep_sample 2 reaches Q900, because the read-level join carries the prep_sample —
    without that term prep_sample 2's read would split across Q900 and Q901, and this
    table would show it.
    """
    assert _combined_table(ft.CoverageScope.PER_SAMPLE, 0.30, **_SHARED_LCG) == [
        (1, 100, 1.0),
        (1, 200, 1.0),
        (2, 100, 1.0),
        (2, 901, 1.0),
    ]


def test_a_read_left_to_the_reference_arm_still_adds_pooled_de_novo_breadth():
    """prep_sample 1 has no genome for c50 here, so precedence leaves read 3 on R300.
    Its [0, 200) on c50 still counts toward the pooled breadth of Q901, prep_sample 2's
    genome holding c50: 700/2000 = 35% clears 30%, where prep_sample 2's own
    [500, 1000) alone is 25% and would not.
    """
    read_3 = (1, 3, 50, 0, 0, 200)
    others = [
        (1, 5, 51, 0, 0, 500),  # Q900 = c51 alone here: 50%, so prep_sample 1 stays in
        (2, 6, 50, 0, 500, 1000),
    ]

    def table(alignment):
        rows = _combined_table(
            threshold=0.30, denovo_map=_D_MAP_WITHOUT_1_C50, denovo_alignment=alignment
        )
        return {(s, g): v for s, g, v in rows}

    values = table([read_3, *others])
    assert values[(1, 300)] == 1.0, "read 3 is counted on the reference arm"
    assert values[(1, 900)] == 1.0, "read 5 alone on Q900"
    assert values[(2, 901)] == 1.0, "and read 3's interval kept Q901 above the threshold"
    assert (2, 901) not in table(others), "without read 3, Q901 is 25% and drops"


def test_a_de_novo_placement_with_no_genome_leaves_the_read_to_the_reference_arm():
    """Precedence is over rollable placements: the DELETE reads the de novo slice
    THROUGH the map, so a run whose membership carries no genome for a contig falls
    back to that read's reference placement instead of dropping it from both arms.

    Dropping Q900's c50 row from the map removes read 3 from the de novo arm; it must
    reappear on R300, which the reference-only control shows is where it would have
    been all along.
    """
    values = {(s, g): v for s, g, v in _combined_table(denovo_map=_D_MAP_WITHOUT_1_C50)}
    assert values[(1, 300)] == 1.0, "read 3 falls back to its reference placement"
    assert values[(1, 900)] == 1.0, "only read 5 is left on Q900"


def test_per_sample_scope_reaches_both_arms():
    """The per-sample survivor set is two `genome_coverage_per_sample` calls in one
    statement; this is the shape that would fail to parse or bind rather than answer
    wrongly. Every genome here clears 1% in the sample that carries it, so the table
    is the pooled one.
    """
    assert _combined_table(scope=ft.CoverageScope.PER_SAMPLE) == _combined_table()


def test_an_unfiltered_combined_table_still_reconciles():
    """At threshold 0 there is no survivor set, no coverage view and no lengths at
    all — so precedence is the only thing left standing between the two arms, and it
    still has to hold. R300 keeps its zero rows; Q900 keeps read 3.
    """
    values = {(s, g): v for s, g, v in _combined_table(threshold=0.0)}
    assert (1, 300) not in values
    assert values[(1, 900)] == 2.0


def test_a_read_the_denovo_arm_won_can_fall_out_of_the_table_entirely():
    """The third consequence of precedence, and the one most easily misread as a
    result: precedence runs at staging, the breadth filter runs after it, and both
    arms inner-join the survivor set. So a read the de novo arm won, on a qiita
    genome that then fails `coverage_threshold`, is gone from the de novo arm by the
    filter and from the reference arm by precedence.

    Q900's contigs are inflated to 100 kb here so 1000 covered bases is 1%, under the
    2% threshold. Read 3 was ALSO placed on R300 by the reference arm, and R300
    survives on sample 2's own read — so the read's reference home is still in the
    table and it still is not counted there.
    """
    fat = {1: [(50, 50_000), (51, 50_000)], 2: [(50, 1000), (52, 1000)]}
    extra_reference = [*_R_ALIGNMENT, (2, 7, 50, 0, 0, 900)]
    with _miint_conn() as conn:
        _stage_combined(conn, threshold=0.02, denovo_lengths=fat)
        # The reference arm keeps a second read on c50 so R300 clears the threshold
        # on its own; without it R300's absence would be ambiguous.
        conn.execute(
            "INSERT INTO alignment_slice "
            + _values(
                [(2, 7, 50, 0, 0, 900)],
                'prep_sample_idx, sequence_idx, feature_idx, flags, "position", stop_position',
                "?::BIGINT, ?::BIGINT, ?::BIGINT, ?::USMALLINT, ?::BIGINT, ?::BIGINT",
            ),
            [2, 7, 50, 0, 0, 900],
        )
        for sql, parameters in ft.ogu_input_statements(
            scope=ft.CoverageScope.POOLED, coverage_threshold=0.02, combined=True
        ):
            conn.execute(sql, parameters)
        populated = conn.execute(ft.ogu_input_count_sql()).fetchone()[0] > 0
        select = ft.woltka_ogu_select_sql() if populated else ft.empty_ogu_select_sql()
        rows = conn.execute(f"SELECT * FROM ({select}) ORDER BY 1, 2").fetchall()

    values = {(s, g): v for s, g, v in rows}
    assert (1, 900) not in values, "Q900 failed the breadth filter"
    assert (1, 300) not in values, "and precedence had already taken read 3 off R300"
    assert (2, 300) in values, (
        "R300 survives on the read the de novo arm never touched — without this the "
        "row above is just a genome nothing covered"
    )
    staged = {row[1] for row in extra_reference} | {row[1] for row in _D_ALIGNMENT}
    assert sum(values.values()) < len(staged), (
        "so the table counts fewer reads than were staged — the documented consequence"
    )


def test_several_rows_of_one_read_within_an_arm_still_count_once():
    """`reconcile`'s module docstring makes "what is counted is unchanged by any of
    this" load-bearing for the whole precedence design, and nothing exercised the
    de novo arm's half of it.

    Read 5 gets a secondary placement on the same contig — two rows, one genome. It
    must contribute what one read contributes, not two: `woltka_ogu` splits across
    DISTINCT `reference` values, and both rows share one. (This says nothing about
    the arms' UNION ALL: within-arm multiplicity flows through one side of it either
    way.)
    """
    with_secondary = [*_D_ALIGNMENT, (1, 5, 51, 256, 100, 600)]
    values = {(s, g): v for s, g, v in _combined_table(denovo_alignment=with_secondary)}
    assert values[(1, 900)] == 2.0, "reads 3 and 5, the secondary adding nothing"


# ---------------------------------------------------------------------------
# The de novo arm's quality gate. The fixture above gives Q900 two contigs (c50, c51)
# and Q901 one shared with it (c50), so excluding either genome is visible in the
# counts AND in what happens to the reads it held.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("completeness", "contamination", "why"),
    [
        (30.0, 1.0, "completeness under the bound"),
        (95.0, 40.0, "contamination over the bound"),
        (None, None, "unscored on both axes"),
        (None, 40.0, "unscored completeness, but over on contamination"),
        (30.0, None, "unscored contamination, but under on completeness"),
    ],
)
def test_a_genome_outside_the_bounds_is_not_in_the_table(completeness, contamination, why):
    """Each way a genome fails, including the two half-measured ones: partial evidence
    still decides, and an unscored axis never counts as passing.

    Q900 is the one moved; Q901 keeps the default scores so the table is not empty and
    the assertion is about one genome rather than the arm.
    """
    quality = [(1, 900, completeness, contamination), (2, 901, 90.0, 2.0)]
    values = {(s, g): v for s, g, v in _combined_table(quality=quality)}
    assert (1, 900) not in values, why
    assert (2, 901) in values, "the other sample's genome is untouched"


def test_the_reads_of_an_excluded_genome_keep_their_reference_placement():
    """The gate's difference from the coverage filter, and the reason it gates the MAP.

    Precedence reads the de novo slice THROUGH the map, so a read whose only de novo
    placement was on an excluded genome is never superseded. Read 3 sits on c50 in both
    arms — Q900 de novo, R300 by reference. Exclude Q900 and read 3 must appear on R300
    for sample 1, where `test_a_read_the_denovo_arm_won_can_fall_out_of_the_table_entirely`
    shows the coverage filter losing exactly such a read from both arms.
    """
    excluded = [(1, 900, 10.0, 1.0), (2, 901, 90.0, 2.0)]
    values = {(s, g): v for s, g, v in _combined_table(quality=excluded)}
    assert (1, 900) not in values
    assert values[(1, 300)] == 1.0, "read 3 fell back to the reference arm, not out"

    # And with Q900 admitted it is the de novo arm that holds it — so the row above is
    # the gate's doing rather than something true either way.
    kept = {(s, g): v for s, g, v in _combined_table()}
    assert (1, 300) not in kept
    assert kept[(1, 900)] == 2.0


def test_the_gate_removes_nothing_from_the_quality_relation():
    """A filter, not a delete: the scores stay readable after the map is staged.

    `reconcile` stages the quality relation for the gate to correlate against, and
    nothing downstream re-reads it today — so this pins that the gate leaves it whole
    rather than consuming it.
    """
    excluded = [(1, 900, 10.0, 1.0), (2, 901, 90.0, 2.0)]
    with _miint_conn() as conn:
        _stage_combined(conn, threshold=0.01, quality=excluded)
        scored = conn.execute(
            f"SELECT genome_id FROM {ft.DENOVO_GENOME_QUALITY_TABLE} ORDER BY genome_id"
        ).fetchall()
        mapped = conn.execute(
            f"SELECT DISTINCT genome_id FROM {ft.DENOVO_MAP_TABLE} ORDER BY genome_id"
        ).fetchall()
    assert scored == [(900,), (901,)], "both genomes' scores survive the gate"
    assert mapped == [(901,)], "only the passing one reaches the map"


def test_a_genome_exactly_on_each_bound_is_kept():
    """Inclusive on both sides, as `test_a_genome_exactly_at_the_threshold_survives`
    pins for the coverage bound."""
    on_the_line = [
        (1, 900, ft.DEFAULT_MIN_COMPLETENESS, ft.DEFAULT_MAX_CONTAMINATION),
        (2, 901, 90.0, 2.0),
    ]
    values = {(s, g): v for s, g, v in _combined_table(quality=on_the_line)}
    assert (1, 900) in values


def test_a_permissive_gate_admits_every_scored_genome():
    """`min_completeness=0` with a large `max_contamination` admits every SCORED genome.

    Not an ungated map: the positive predicate excludes a NULL at every bound, which is
    why a run with an unscored subject is refused before staging instead."""
    poor = [(1, 900, 0.5, 90.0), (2, 901, 0.5, 90.0)]
    values = _combined_table(quality=poor, min_completeness=0.0, max_contamination=1000.0)
    assert {(s, g) for s, g, _ in values} >= {(1, 900), (2, 901)}


def test_the_gate_does_not_judge_the_reference_arm():
    """Reference genomes carry no CheckM row, so a gate that reached them would empty
    the reference arm rather than filter it. Excluding BOTH qiita genomes must leave
    the reference-only table exactly as it is, reconciliation and all.
    """
    none_pass = [(1, 900, 1.0, 99.0), (2, 901, 1.0, 99.0)]
    combined = _combined_table(quality=none_pass)
    assert {(s, g) for s, g, _ in combined} == {(1, 100), (1, 200), (1, 300), (2, 100)}, (
        "every reference genome, including R300 with read 3 back on it"
    )


@pytest.mark.parametrize(
    ("min_completeness", "max_contamination"),
    [(-0.1, 10.0), (100.1, 10.0), (50.0, -0.1)],
)
def test_the_gate_refuses_a_bound_that_is_not_a_percentage(min_completeness, max_contamination):
    """The shared backstop, for the next consumer: each caller also validates at its own
    boundary (the job's Pydantic `Field`), but out of range the failure is silent either
    way — permissive below 0, empty above 100.
    """
    with pytest.raises(ValueError, match="percentage"):
        ft.denovo_map_statements(
            map_source="m",
            quality_source="q",
            min_completeness=min_completeness,
            max_contamination=max_contamination,
        )


def test_the_gate_accepts_a_contamination_above_100():
    """No ceiling on contamination: nothing here fixes one, and CheckM's range is not
    something this repo has measured."""
    assert ft.denovo_map_statements(
        map_source="m", quality_source="q", min_completeness=50.0, max_contamination=1000.0
    )[1][1] == [50.0, 1000.0]


def test_the_gate_refuses_a_nan_bound():
    """NaN reaches here. The route validates `action_context` against the action's
    JSON Schema, and `{"type":"number","minimum":0,"maximum":100}` ACCEPTS NaN —
    probed on the pinned jsonschema — because every comparison against it is false;
    `json.loads` also accepts the non-standard `NaN` literal by default.

    A NaN bound is not inert: `completeness >= NaN` is false for every row, so the de
    novo arm empties and the table reads as reference-only. The `not 0 <= x <= 100`
    spelling is what rejects it — the equivalent-looking `x < 0 or x > 100` would let it
    through — which is why this is pinned rather than left to the shape of the
    expression.
    """
    for bad in ({"min_completeness": float("nan")}, {"max_contamination": float("nan")}):
        kwargs = {"min_completeness": 50.0, "max_contamination": 10.0} | bad
        with pytest.raises(ValueError, match="percentage"):
            ft.denovo_map_statements(map_source="m", quality_source="q", **kwargs)
