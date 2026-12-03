"""Repository functions for qiita.assembly_membership and qiita.assembly_sample.

The assembly analog of the reference_membership INSERT that
`qiita_control_plane.actions.library.write_membership` performs inline: a bulk,
idempotent link of a prep_sample's assembly RUN (processing_idx) contigs — each a
qiita.feature minted via the SHARED mint-features path — to the bin they belong to
(kind, bin_id; the kind value set is enumerated in
`qiita_common.assembly_constants`). The DuckDB-side JOIN (bin_map x manifest x
feature_map -> (kind, bin_id, feature_idx)) and the batch streaming live in the
library primitive; this module owns only the raw bulk-insert SQL, mirroring
repositories.processing owning qiita.mint_processing's call. It also owns
`assembly_genome_source_id`, the one definition of which qiita.genome an assembled
subject mints as — the inline write and the backfill both call it.

It also owns qiita.assembly_sample, the per-(processing_idx, prep_sample)
completion gate — the assembly twin of qiita.mask_sample / qiita.alignment_sample.
Its contract lives on `fetch_assembly_sample_state` below.
"""

from dataclasses import dataclass

import asyncpg
from qiita_common.api_paths import URL_PROCESSING_SAMPLE_STATUS
from qiita_common.assembly_constants import KIND_LCG, KIND_MAG
from qiita_common.hashing import canonical_params_hash
from qiita_common.models import AssemblySampleState

from . import gate_state_literal, require_transaction

# The `assembly_sample` states, asserted against the Literal so a renamed member fails
# at import rather than matching no rows. The service's comparisons against the gate
# import them and this module's SQL binds them; the user CLI, which imports nothing
# from `repositories`, checks its own pair against the Literal. A consumer of contigs
# proceeds on `completed` alone (`no_data` being "nothing to consume");
# `fetch_assembly_sample_state` is the contract.
ASSEMBLY_SAMPLE_COMPLETED = gate_state_literal("completed", AssemblySampleState)
ASSEMBLY_SAMPLE_NO_DATA = gate_state_literal("no_data", AssemblySampleState)
ASSEMBLY_SAMPLE_PENDING = gate_state_literal("pending", AssemblySampleState)
ASSEMBLY_SAMPLE_INVALIDATED = gate_state_literal("invalidated", AssemblySampleState)


def assembly_genome_source_id(
    *, prep_sample_idx: int, processing_idx: int, kind: str, bin_id: str
) -> str:
    """The `qiita.genome.source_id` for one assembled subject, shared by the inline
    mint and the backfill so the two cannot disagree about which genome a contig
    belongs to.

    The tuple is the subject's identity minus the contig: one genome per
    ``(prep_sample_idx, processing_idx, kind, bin_id)``, which is
    `assembly_membership`'s PRIMARY KEY without ``feature_idx``. `processing_idx` is
    in it because a prep_sample re-assembled under different params yields different
    contigs, so its bins are different genomes.

    A hash of the tuple rather than the contig bytes: `qiita.genome.prep_sample_idx`
    is a scalar FK, so two prep_samples assembling a byte-identical single-contig
    genome would collapse onto one row that can record only one origin.

    `(source, source_id)` is UNIQUE, so a future change to this tuple mints NEW
    genomes rather than corrupting existing ones — the same property
    `alignment_definition` relies on. That is why there is no scheme discriminator.
    """
    return canonical_params_hash(
        {
            "prep_sample_idx": prep_sample_idx,
            "processing_idx": processing_idx,
            "kind": kind,
            "bin_id": bin_id,
        }
    ).hex()


async def insert_assembly_membership_rows(
    conn: asyncpg.Connection,
    *,
    prep_sample_idx: int,
    processing_idx: int,
    kinds: list[str],
    bin_ids: list[str],
    feature_idxs: list[int],
    genome_idxs: list[int],
    raw_names: list[str | None],
    circularities: list[str | None],
    depths: list[float | None],
    mults: list[float | None],
) -> int:
    """Bulk-insert one chunk of assembly_membership rows; return the count of rows
    written or re-stamped.

    The lists are positionally aligned: row i links
    ``(prep_sample_idx, processing_idx, kinds[i], bin_ids[i], feature_idxs[i])`` to
    ``genome_idxs[i]``, the genome its subject was minted as, and carries that
    contig's ``raw_names[i]`` / ``circularities[i]`` / ``depths[i]`` / ``mults[i]``
    — the assembler's own report, any of which may be None. Their meaning is on the
    columns themselves; do not restate it here.

    ``DO UPDATE`` on the natural PK. The conflict fires on a workflow retried from
    the start and on any run over rows a backfill already created; under
    ``DO NOTHING`` those rows would keep whatever ``genome_idx`` they had, including
    the NULL a pre-mint row carries. What a NULL costs a reader is on the column's
    own comment. Re-stamping converges instead.

    **The caller must not hand this a duplicated key.** Postgres refuses to let one
    ``ON CONFLICT DO UPDATE`` touch a conflict target twice, which the ``DO NOTHING``
    form tolerated; `ASSEMBLY_MEMBERSHIP_JOIN_SQL` groups on exactly this key, which
    is what guarantees it. Caught below rather than left to leak: it arrives as SQLSTATE
    21000 (qiita-probed), which is outside `IntegrityConstraintViolationError`
    entirely, so the FK arm cannot cover it.

    That also decides what the return counts. ``RETURNING`` fires for updated rows
    too, so this is "rows this chunk wrote or re-stamped", NOT "rows newly linked" —
    a replay reports its full chunk rather than zero. `write_assembly_membership`
    derives its collapse report from the manifest, not from this, so nothing reads
    it as a novelty count.

    Wraps asyncpg.ForeignKeyViolationError into a ValueError so the caller surfaces
    a structured error instead of leaking the asyncpg exception (a feature_idx that
    isn't in qiita.feature, or a genome_idx that isn't in qiita.genome, means the
    caller's upstream produced inconsistent inputs).
    """
    if not feature_idxs:
        return 0
    try:
        rows = await conn.fetch(
            "INSERT INTO qiita.assembly_membership"
            " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx,"
            "  raw_name, circularity, depth, mult)"
            " SELECT $1, $2, k, b, f, g, rn, c, d, m"
            " FROM unnest($3::text[], $4::text[], $5::bigint[], $6::bigint[],"
            "             $7::text[], $8::text[], $9::double precision[],"
            "             $10::double precision[])"
            "      AS t(k, b, f, g, rn, c, d, m)"
            " ON CONFLICT (prep_sample_idx, processing_idx, kind, bin_id, feature_idx)"
            # The attributes re-stamp alongside genome_idx so a replay over rows
            # written before the sidecar existed converges rather than keeping
            # their NULLs. COALESCE, unlike genome_idx's plain assignment, because
            # genome_idx is recomputed on every run while an attribute can be
            # absent: they describe one finished assembly, so an incoming NULL
            # means "this run did not report it", never "it became nothing", and
            # must not erase a value an earlier pass recorded.
            " DO UPDATE SET genome_idx = EXCLUDED.genome_idx,"
            "   raw_name = COALESCE(EXCLUDED.raw_name, qiita.assembly_membership.raw_name),"
            "   circularity = COALESCE(EXCLUDED.circularity,"
            "     qiita.assembly_membership.circularity),"
            "   depth = COALESCE(EXCLUDED.depth, qiita.assembly_membership.depth),"
            "   mult = COALESCE(EXCLUDED.mult, qiita.assembly_membership.mult)"
            " RETURNING feature_idx",
            prep_sample_idx,
            processing_idx,
            kinds,
            bin_ids,
            feature_idxs,
            genome_idxs,
            raw_names,
            circularities,
            depths,
            mults,
        )
    except asyncpg.ForeignKeyViolationError as exc:
        raise ValueError(
            "One or more feature_idx / genome_idx / prep_sample_idx / processing_idx "
            "values do not exist"
        ) from exc
    except asyncpg.CardinalityViolationError as exc:
        raise ValueError(
            "the same (kind, bin_id, feature_idx) was submitted twice in one chunk, "
            "which this upsert cannot resolve — the caller's query must group on "
            "that key (see ASSEMBLY_MEMBERSHIP_JOIN_SQL)"
        ) from exc
    return len(rows)


# =============================================================================
# assembly_sample gate (per-(processing_idx, prep_sample) completion)
# =============================================================================
# One row per (run, sample). Read contract: `fetch_assembly_sample_state`.


async def create_assembly_sample_pending(
    conn: asyncpg.Connection,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> None:
    """Materialize the `(processing_idx, prep_sample_idx)` gate row at 'pending'.

    Idempotent: the same params re-resolve to the same processing_idx, so a
    resumed or redriven ticket runs this again over whatever the last run left. It
    reopens 'no_data' and leaves 'completed' — the same asymmetry
    `upsert_assembly_sample_no_data` is guarded on, for the reason stated there.
    'no_data' says the run that wrote it assembled nothing; a new run of the same
    identity has not finished, so leaving it would have the gate answer for a run
    that is still going — and answer 'no_data' about a run that may go on to FAIL.

    'invalidated' is left standing for a third reason: a withdrawal is a judgment
    someone made about a stored contig set, and a redrive does not quietly
    overturn it. The re-run proceeds, and its terminal write is what refuses —
    see `upsert_assembly_sample_completed`.

    The reopen composes with 'pending' never being closed on a failure path: a run
    that ends 'no_data', followed by one that reopens the row and then FAILs,
    leaves 'pending' standing with the earlier terminal answer overwritten and no
    sweeper to restore it. Another re-run under the same params re-resolves the
    same key and can close it; nothing else will.

    Twin of `repositories.block.create_mask_sample_pending`, one sample at a time
    — assembly is per-sample-ticket, not a block fan-out. Those twins have no
    'no_data' state, so their unconditional DO NOTHING is the same rule with one
    arm.
    """
    require_transaction(conn)
    await conn.execute(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)"
        " ON CONFLICT (processing_idx, prep_sample_idx) DO UPDATE SET state = $3"
        "   WHERE qiita.assembly_sample.state = $4",
        processing_idx,
        prep_sample_idx,
        ASSEMBLY_SAMPLE_PENDING,
        ASSEMBLY_SAMPLE_NO_DATA,
    )


class AssemblySampleInvalidated(Exception):
    """Raised when an assembly run tries to complete a `(processing_idx,
    prep_sample)` pair whose previous run was withdrawn.

    Withdrawal is a judgment someone made about a stored contig set, so a
    redrive does not quietly overturn it: the fresh contigs land in DuckLake, the
    gate stays 'invalidated', and consumers keep refusing until someone restores
    the pair via PATCH /processing/{processing_idx}/sample-status. The
    alternative is a re-run under the same params — the params are what the
    identity hashes, so it IS the same run — re-completing what it was withdrawn
    for, with nothing said. Twin of
    `repositories.block.MaskSampleInvalidated`."""

    def __init__(self, *, processing_idx: int, prep_sample_idx: int) -> None:
        self.processing_idx = processing_idx
        self.prep_sample_idx = prep_sample_idx
        super().__init__(
            f"assembly run {processing_idx} for prep_sample {prep_sample_idx} was "
            "invalidated; an assembly run cannot complete it. Restore it via "
            f"PATCH {URL_PROCESSING_SAMPLE_STATUS.format(processing_idx=processing_idx)} "
            "once the output is trusted."
        )


async def upsert_assembly_sample_completed(
    conn: asyncpg.Connection,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> None:
    """Write the `(processing_idx, prep_sample_idx)` gate row to 'completed'.

    The `finalize-assembly-sample` terminal action's writer. An upsert rather
    than an UPDATE so it stands alone on a ticket whose pending row was never
    written, and re-affirms 'completed' on a workflow retried from the start.

    Guarded only against 'invalidated', where `upsert_assembly_sample_no_data` is
    also guarded against 'completed': 'completed' is reachable from every state a
    RUN produces, a prior run's 'no_data' included. It is not reachable from the
    one state a PERSON produces — raises `AssemblySampleInvalidated` there, since
    the DO UPDATE leaves such a row alone rather than silently re-completing it.

    Raises on the empty return directly, where the mask twin
    (`repositories.block.upsert_mask_sample_completed`) re-reads the row first:
    this guard names one state, so an unmoved row has one explanation, while the
    twin's writers guard on two and have to tell withdrawal from idempotence.
    """
    require_transaction(conn)
    written = await conn.fetchval(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)"
        " ON CONFLICT (processing_idx, prep_sample_idx) DO UPDATE SET state = $3"
        "   WHERE qiita.assembly_sample.state <> $4"
        " RETURNING prep_sample_idx",
        processing_idx,
        prep_sample_idx,
        ASSEMBLY_SAMPLE_COMPLETED,
        ASSEMBLY_SAMPLE_INVALIDATED,
    )
    if written is None:
        raise AssemblySampleInvalidated(
            processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )


async def upsert_assembly_sample_no_data(
    conn: asyncpg.Connection,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> str | None:
    """Write the `(processing_idx, prep_sample_idx)` gate row to 'no_data'; return
    None when it was written, else the state the guard left standing.

    The other terminal writer: assembly_hash raised StepNoData, so the workflow
    stops before `finalize-assembly-sample` and the runner closes the gate here.

    The DO UPDATE is guarded on the row holding neither of the two states this
    write must not overturn, which is the asymmetry with
    `upsert_assembly_sample_completed` above:

      * 'completed' — an earlier run under the same processing_idx left contigs
        in DuckLake; a later run of that identity finding none does not remove
        them, so writing 'no_data' over it would make the gate deny rows that are
        there. The gate then reads 'completed' while the ticket that just ended
        reads NO_DATA over the same (run, sample).
      * 'invalidated' — someone withdrew this pair, and a re-run does not
        overturn that judgment (`AssemblySampleInvalidated` states why for the
        completing twin).

    Unlike the mask twin (`repositories.block.upsert_mask_sample_completed`) this
    does not raise on either: both standing states are still the answer a
    consumer asking for contigs needs, and this write is on a path that has
    already ended. The return value is what lets the caller say which one held —
    `runner._processing._record_assembly_gate_no_data` logs it.
    """
    require_transaction(conn)
    written = await conn.fetchval(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)"
        " ON CONFLICT (processing_idx, prep_sample_idx) DO UPDATE SET state = $3"
        "   WHERE qiita.assembly_sample.state NOT IN ($4, $5)"
        " RETURNING prep_sample_idx",
        processing_idx,
        prep_sample_idx,
        ASSEMBLY_SAMPLE_NO_DATA,
        ASSEMBLY_SAMPLE_COMPLETED,
        ASSEMBLY_SAMPLE_INVALIDATED,
    )
    if written is not None:
        return None
    # Re-read rather than infer: the guard names two states and the caller's log
    # line has to say which one actually stands.
    return await fetch_assembly_sample_state(
        conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
    )


async def fetch_assembly_sample_state(
    conn: asyncpg.Connection | asyncpg.Pool,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> str | None:
    """Return the `(processing_idx, prep_sample_idx)` gate row's state, or None
    when no row exists.

    The assembly_sample gate contract (canonical statement; other consumers point
    here rather than restate it). Three states are written first-class by the
    assembly workflow: 'pending' when the runner mints the run identity, then
    'completed' at the terminal `finalize-assembly-sample` action, or 'no_data'
    when assembly_hash found no contig of any kind and the ticket ended NO_DATA.
    A fourth, 'invalidated', is written by an operator withdrawing a completed
    run whose contigs are not trustworthy — a judgment about one RUN, distinct
    from deprecating the CONFIG (`ProcessingStatus`).

    The invariant: completion is read from this state, never from the presence of
    qiita.assembly_membership or DuckLake rows — the assembly tail writes those
    across several entries, so a partial footprint is indistinguishable from a
    finished one by row presence alone. A consumer that needs contigs proceeds
    ONLY on 'completed', rejecting None (absence is never "assembled"), 'pending',
    'no_data' (there are none) and 'invalidated' (there are, and they are
    withdrawn). Expressing withdrawal as a state value rather than a column beside
    it is what makes that hold without every consumer growing a second check.
    {'completed', 'no_data', 'invalidated'} is the terminal set, for a consumer
    asking only whether the run is over.

    Terminal is per-run, not per-key: a re-run of the same identity can reopen a
    row this read reported terminal, so a consumer holding an earlier 'no_data'
    can read 'pending' on the next call. Which state reopens, and why, is on
    `create_assembly_sample_pending`.

    None also covers a sample the run never reached: a ticket whose masked
    pass-set is empty raises StepNoData in the runner's pre-loop input resolver,
    which runs before the processing_idx mint, so there is no key to write a row
    under. The identity itself may still exist — another sample's ticket under the
    same params mints the same processing_idx — so a consumer holding one can ask
    about such a sample and get None. The ticket carries that outcome; this gate
    does not.

    'pending' likewise outlives a ticket that FAILED or was cancelled. The only
    terminal writers are `finalize-assembly-sample` and the runner's StepNoData
    handler, and nothing sweeps, so the row goes on reading "not over" for a run
    that has ended — read the work_ticket for that, as in the None case above. It
    is a stale row rather than a wrong answer: a consumer that needs contigs reads
    'completed' alone, and no submit-time site refuses a re-run over a 'pending'
    row (qiita.alignment_sample's gate rows do gate the align planner; this gate
    has no such consumer), so a resubmission under the same params re-resolves the
    same key and closes it.

    Point-in-time read: no FOR UPDATE, no transaction requirement, and it accepts
    a pool or a connection — it gates a read, it does not finalize.
    """
    return await conn.fetchval(
        "SELECT state FROM qiita.assembly_sample"
        " WHERE processing_idx = $1 AND prep_sample_idx = $2",
        processing_idx,
        prep_sample_idx,
    )


async def fetch_assembly_sample_states(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    processing_idx: int,
    prep_sample_idx: list[int],
) -> dict[int, str]:
    """The gate state of every named sample under one run, as
    ``{prep_sample_idx: state}``. Samples with no row are ABSENT from the result,
    which is the None `fetch_assembly_sample_state` returns, spelled for a cohort.

    The bulk form, for a consumer deciding a whole cohort at once rather than
    asking per sample. The contract those states carry is on
    `fetch_assembly_sample_state` and is not repeated here.
    """
    rows = await db.fetch(
        "SELECT prep_sample_idx, state FROM qiita.assembly_sample"
        " WHERE processing_idx = $1 AND prep_sample_idx = ANY($2)",
        processing_idx,
        prep_sample_idx,
    )
    return {r["prep_sample_idx"]: r["state"] for r in rows}


@dataclass(frozen=True)
class DenovoArmCohort:
    """Which members of a combined feature table's cohort the de novo arm covers.

    ``expected``: assembled (``completed``), so a de novo ``alignment_sample`` row is
    required. ``unusable``: neither ``completed`` nor ``no_data`` (``None`` when the
    run has no row), which no table may be built over. Every other member is
    ``no_data``: nothing was assembled, so it is reference-only."""

    expected: list[int]
    unusable: dict[int, str | None]


async def classify_denovo_arm_cohort(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    processing_idx: int,
    prep_sample_idx: list[int],
) -> DenovoArmCohort:
    """Split a combined table's cohort by its assembly gate under `processing_idx`.

    The one definition of which members the de novo arm must cover, read by the
    feature-table submit (`runner/_feature_table._apply_arm_gate`, which states why
    each state lands where it does) and by the alignment DoGet's re-check at mint."""
    states = await fetch_assembly_sample_states(
        db, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
    )
    return DenovoArmCohort(
        expected=[idx for idx in prep_sample_idx if states.get(idx) == ASSEMBLY_SAMPLE_COMPLETED],
        unusable={
            idx: states.get(idx)
            for idx in prep_sample_idx
            if states.get(idx) not in (ASSEMBLY_SAMPLE_COMPLETED, ASSEMBLY_SAMPLE_NO_DATA)
        },
    )


# The de novo arm's feature -> genome row set, shared verbatim between the Parquet
# the compute job reads and the REST map a client reads — the assembly twin of
# `reference_membership.GENOME_MAP_PAIRS_SQL`, and shared for the same reason:
# the two drivers must not disagree about which contigs have a genome.
#
# `$1` is the prep_sample_idx COHORT (an array — the REST read passes one sample,
# the cohort export passes the lot), `$2` the processing_idx. **Both terms,
# always.** The pair is the assembly RUN, and a contig is content-addressed across
# runs and samples alike: dropping processing_idx returns one contig once per run
# that produced it, dropping prep_sample_idx returns it once per sample. Either way
# a consumer joining on the contig gets rows it did not ask for.
#
# `genome_idx IS NOT NULL` is the completeness filter, and the reason
# `count_assembly_membership_without_genome` exists beside it: a NULL is a run whose
# memberships predate the genome mint, and silently dropping those contigs would
# give their genomes a short denominator rather than an error.
#
# `_ASSEMBLY_GENOME_MAP_KIND` is the other filter, and it is a design decision rather
# than a completeness one. An UNBINNED contig is what no refined bin claimed, and for
# that kind `bin_id` is the contig id itself, so the genome mint gives every residue
# contig a genome of its own: on the deploy host, 820,094 of the 1,002,979 membership
# rows, five single-fragment genomes for every assembled one. Off the map, their
# alignments no longer roll up to a reported genome. They are NOT removed from the
# alignment itself — the assembly DoGet scopes on (prep_sample_idx, processing_idx)
# with no kind predicate, so those contigs are still streamed and still aligned
# against — and they stay queryable in qiita.assembly_membership.
#
# EXCLUDED because an unbinned contig is a thing we cannot yet identify: if it did not
# bin, we do not know what it is, and it may be real, noise, or something else. That is
# the same reason the class IS stored — the lake keeps the question askable later, while
# a feature table would assert an answer nobody has. Storing broadly and using narrowly
# are the two halves of one decision.
#
# Scoring does not change it. checkm.sh scores the residue above a length cut, but a
# completeness figure does not identify a contig; it is the evidence a revisit would
# need in place of a guess. The decision is "not right now", not "never".
#
# Two things make a revisit non-casual. This predicate keys on `kind`, not on length or
# on having a `bin_quality` row, so admitting a subset would change what KIND of
# question it asks. And it sets the denominator of every de novo feature table — what
# fraction of a sample's reads roll up to a reported genome — so it moves results, not
# plumbing. The natural place for it is therefore not here: a quality gate at
# estimate-feature-table admits on quality at QUERY time, where "which members of a
# class" is the ordinary form of the question rather than an awkward one for a kind
# filter. That gate now exists (`analytic.denovo_map_statements`) and judges the MAG and
# LCG this predicate admits; whether UNBINNED should join them is still open, and is the
# assay decision above rather than a consequence of the gate existing.
#
# An ALLOWLIST, not `<> UNBINNED`: `qiita_common.assembly_constants` states that the
# kind set is meant to extend without a migration, so a denylist would admit a kind
# nobody had considered here into every de novo feature table. A new kind has to be
# added to this tuple to reach the map.
#
# The mint is not filtered to match: `write_assembly_membership` still mints a
# qiita.genome per (prep_sample_idx, processing_idx, kind, bin_id), UNBINNED included,
# so those rows exist and are simply not admitted here — store broadly, filter at the
# read. They are inert off the map: the assembly path records its edge on
# `assembly_membership.genome_idx`, never on `qiita.feature_genome`, so an assembly
# genome stays outside the reference graph and the global reference_exclusion
# blocklist that expands through that junction —
# `test_a_shared_contig_never_reaches_the_reference_graph` pins it.
_ASSEMBLY_GENOME_MAP_FROM = " FROM qiita.assembly_membership am"
_ASSEMBLY_GENOME_MAP_KINDS = (KIND_MAG, KIND_LCG)
_ASSEMBLY_GENOME_MAP_KIND = (
    " AND am.kind IN (" + ", ".join(f"'{k}'" for k in _ASSEMBLY_GENOME_MAP_KINDS) + ")"
)
_ASSEMBLY_GENOME_MAP_WHERE = (
    " WHERE am.prep_sample_idx = ANY($1) AND am.processing_idx = $2"
    " AND am.genome_idx IS NOT NULL" + _ASSEMBLY_GENOME_MAP_KIND
)
ASSEMBLY_GENOME_MAP_PAIRS_SQL = _ASSEMBLY_GENOME_MAP_FROM + _ASSEMBLY_GENOME_MAP_WHERE

# The fetch alone needs the genome row, for the provenance columns the REST entry
# carries. Not folded into the fragment above, for the reason its reference twin
# gives: `genome_idx` is FK'd and filtered NOT NULL here, so the join can neither
# drop nor duplicate a row, and a count that carries it pays for an answer that
# cannot differ.
_ASSEMBLY_GENOME_SOURCE_JOIN = " JOIN qiita.genome g ON g.genome_idx = am.genome_idx"

# The four-column, ordered row set BOTH map forms serve — the capped JSON read
# (`fetch_assembly_genome_map`, which appends its LIMIT as `$3`) and the uncapped
# Parquet body (`actions.library.assembly_genome_map_parquet`, which binds no
# further placeholder). The reference twin `GENOME_MAP_ROWS_SQL` carries why the
# text is shared rather than copied.
ASSEMBLY_GENOME_MAP_ROWS_SQL = (
    "SELECT DISTINCT am.feature_idx, am.genome_idx, g.source, g.source_id"
    + _ASSEMBLY_GENOME_MAP_FROM
    + _ASSEMBLY_GENOME_SOURCE_JOIN
    + _ASSEMBLY_GENOME_MAP_WHERE
    + " ORDER BY am.feature_idx, am.genome_idx"
)

# A cohort's de novo genome map: the distinct (prep_sample_idx, feature_idx,
# genome_idx) rows of `ASSEMBLY_GENOME_MAP_PAIRS_SQL`. $1 the cohort's
# prep_sample_idx list, $2 the run's processing_idx.
ASSEMBLY_MEMBER_GENOME_SQL = (
    "SELECT DISTINCT am.prep_sample_idx, am.feature_idx, am.genome_idx"
    + ASSEMBLY_GENOME_MAP_PAIRS_SQL
)


async def fetch_assembly_genome_subject(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idx: list[int],
    processing_idx: int,
) -> list[asyncpg.Record]:
    """One assembly run's `(prep_sample_idx, kind, bin_id, genome_idx)` subjects for a
    whole cohort.

    **The bridge the lake cannot cross.** CheckM scores a SUBJECT, and the DuckLake
    `bin_quality` rows it produces are keyed `(prep_sample_idx, processing_idx, kind,
    bin_id)` with no `feature_idx`; `genome_idx` is this column, here. A consumer
    holding streamed quality rows and a genome-keyed relation has no column joining
    them until this supplies one.

    The same PREDICATE as `fetch_assembly_genome_map` and the cohort export —
    `ASSEMBLY_GENOME_MAP_PAIRS_SQL`, not a copy of it — so the subjects this returns
    speak for exactly the genomes those admit. The row sets differ in cardinality
    (this one is per subject, theirs per contig); what must not differ is which
    genomes exist, because a genome on the map that this misses reaches a consumer
    with no scores and no way to tell that from a subject CheckM did not score.

    DISTINCT collapses a subject's contigs to one row: the mint is keyed on
    `(prep_sample_idx, processing_idx, kind, bin_id)`, so a refined bin's hundreds of
    contigs carry one genome between them. Two rows surviving for one subject would
    mean a stored `genome_idx` disagreeing with the key it was minted from, which
    nothing constrains — this column's own migration comment says so.

    No `limit`, unlike `fetch_assembly_genome_map`: that one answers a REST read and
    caps what a client can pull, this one feeds a join whose left side must be the
    whole cohort or the join silently drops genomes.
    """
    return await db.fetch(
        "SELECT DISTINCT am.prep_sample_idx, am.kind, am.bin_id, am.genome_idx"
        + ASSEMBLY_GENOME_MAP_PAIRS_SQL,
        prep_sample_idx,
        processing_idx,
    )


async def fetch_assembly_genome_map(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idx: int,
    processing_idx: int,
    limit: int,
) -> list[asyncpg.Record]:
    """One assembly run's contig → genome lookup: one row per (feature, genome)
    pair with the genome's `source` / `source_id`, ordered by (feature_idx,
    genome_idx), at most `limit` rows.

    DISTINCT, unlike its reference twin: the membership key carries `(kind, bin_id)`,
    so one contig can appear on several rows of one run. Repeats collapse only when
    they also agree on the genome; a contig that belongs to two genomes of the run
    keeps both pairs, which `analytic.reconcile.denovo_map_table_sql` explains.
    """
    return await db.fetch(
        ASSEMBLY_GENOME_MAP_ROWS_SQL + " LIMIT $3",
        [prep_sample_idx],
        processing_idx,
        limit,
    )


async def count_assembly_genome_map(
    db: asyncpg.Pool | asyncpg.Connection, *, prep_sample_idx: int, processing_idx: int
) -> int:
    """How many (feature, genome) pairs `fetch_assembly_genome_map` would return
    uncapped — the size a refusal names."""
    return await db.fetchval(
        "SELECT count(*) FROM (SELECT DISTINCT am.feature_idx, am.genome_idx"
        + ASSEMBLY_GENOME_MAP_PAIRS_SQL
        + ")",
        [prep_sample_idx],
        processing_idx,
    )


async def count_assembly_membership_without_genome(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idx: list[int],
    processing_idx: int,
) -> dict[int, int]:
    """How many membership rows carry no `genome_idx`, per named prep_sample.
    prep_samples with none are ABSENT from the result, so an empty dict is a clean
    run.

    The completeness check the map's `IS NOT NULL` filter needs behind it. A run
    whose memberships predate the genome mint yields a map that silently omits
    those contigs, and the omission is not visible in the result: the genomes they
    belong to keep their other contigs, so their length denominators come back
    short and their breadth of coverage comes back high. A caller staging this map
    refuses on a non-empty result rather than building a table over it — the
    assembly-genome backfill is what makes it empty.

    Cohort-shaped like the two reads above, so a caller checking a whole cohort
    makes one round trip and its refusal can name every offender rather than the
    first.

    Filtered to the same kinds the map admits, so it counts only rows the map would
    otherwise have used. Counting an UNBINNED row here would refuse a cohort over a
    gap that cannot reach the table.
    """
    rows = await db.fetch(
        "SELECT am.prep_sample_idx, count(*) AS n"
        + _ASSEMBLY_GENOME_MAP_FROM
        + " WHERE am.prep_sample_idx = ANY($1) AND am.processing_idx = $2"
        " AND am.genome_idx IS NULL"
        + _ASSEMBLY_GENOME_MAP_KIND
        + " GROUP BY am.prep_sample_idx ORDER BY am.prep_sample_idx",
        prep_sample_idx,
        processing_idx,
    )
    return {r["prep_sample_idx"]: r["n"] for r in rows}


# =============================================================================
# The export reads: every membership row of one run, and the readable roster
# =============================================================================

# One run's membership rows, every kind, with the assembler's report — the row set
# both membership forms serve (the capped JSON read appends its LIMIT as `$3`; the
# uncapped Parquet body binds nothing further). No `genome_idx` and no kind
# allowlist, which are the two things that separate it from the genome map: an
# export names a subject by `(kind, bin_id)`, and a residue contig is a subject a
# person may want to look at even though no feature table counts it.
#
# The Postgres copy, which keeps a superseded row where the lake's copy replaced it
# (`routes/assembly.py` module docstring). A consumer pairing these rows with the
# run's streamed contigs compares the two feature sets rather than trusting either.
ASSEMBLY_MEMBERSHIP_ROWS_SQL = (
    "SELECT feature_idx, kind, bin_id, raw_name, circularity, depth, mult"
    " FROM qiita.assembly_membership"
    " WHERE prep_sample_idx = $1 AND processing_idx = $2"
    " ORDER BY kind, bin_id, feature_idx"
)


async def fetch_assembly_membership(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idx: int,
    processing_idx: int,
    limit: int,
) -> list[asyncpg.Record]:
    """At most `limit` of one run's membership rows, in `ASSEMBLY_MEMBERSHIP_ROWS_SQL`
    order."""
    return await db.fetch(
        ASSEMBLY_MEMBERSHIP_ROWS_SQL + " LIMIT $3", prep_sample_idx, processing_idx, limit
    )


async def count_assembly_membership(
    db: asyncpg.Pool | asyncpg.Connection, *, prep_sample_idx: int, processing_idx: int
) -> int:
    """How many rows `fetch_assembly_membership` would return uncapped."""
    return await db.fetchval(
        "SELECT count(*) FROM qiita.assembly_membership"
        " WHERE prep_sample_idx = $1 AND processing_idx = $2",
        prep_sample_idx,
        processing_idx,
    )
