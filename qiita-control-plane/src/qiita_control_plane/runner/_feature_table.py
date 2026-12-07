"""Runner resolver for the metagenomic feature-table (OGU) workflow.

Runs at SUBMIT (before the step loop), gated on a step consuming
``genome_map_path``. Given the ticket's ``action_context`` (``alignment_idx`` +
the explicit ``prep_sample_idx`` cohort) and the reference-scoped ticket's
``reference_idx`` (a framework scope scalar), it:

1. verifies the ticket names a real alignment whose reference matches the scope
   (an alignment carries its own reference; a mismatch would make the genome map,
   the per-feature lengths, and the alignment's ``feature_idx`` belong to
   different references and silently drop everything at coverage/OGU time);
2. refuses an incomplete cohort — any ``prep_sample_idx`` not ``completed`` in
   ``alignment_sample`` — because a partial cohort would build a table over an
   incomplete alignment (this is the completeness gate the DoGet mint route
   delegates upstream); and
3. stages the reference's ``feature_idx -> genome_idx`` map as a workspace
   Parquet the compute job reads (Postgres data; the alignment slice and
   per-feature lengths stream from the data plane at job runtime instead).

When ``action_context`` carries ``denovo_alignment_idx`` the ticket asks for a
COMBINED table and the resolver does all three again for the de novo arm: it
validates that alignment addresses assemblies at the reference arm's mask, applies
the per-sample arm gate (``_ARM_GATE``), and stages a second map. Absent that key
nothing below runs and the resolver's behavior is unchanged.

That arm also stages a THIRD Parquet the reference arm has no counterpart for — the
assembled genomes' CheckM scores — and it is the one thing here that reads the data
plane as well as Postgres, because neither store holds the whole of it
(``denovo_genome_quality`` carries why).

``reference_idx`` is deliberately NOT injected as a binding: a reference-scoped
ticket already flows it to the job as a scope scalar
(``SCOPE_SCALARS_BY_KIND[REFERENCE]``), and re-binding it via ``params:`` would
collide with that injection.
"""

import asyncio
import json
from pathlib import Path
from typing import Any

import asyncpg
import pyarrow as pa
from qiita_common.denovo_genome_quality import unscored_genome_detail
from qiita_common.models import AlignmentDefinitionStatus
from qiita_common.parquet import PARQUET_OPTS_INTERMEDIATE, validate_parquet_path

from ..actions.library import export_assembly_member_genome, export_member_genome
from ..denovo_genome_quality import (
    BinQualityFetchError,
    fetch_denovo_genome_quality,
)
from ..feature_table import (
    denovo_alignment_processing_idx,
    denovo_assembly_deprecation_error,
    parse_feature_table_denovo,
    parse_feature_table_scope,
)
from ..miint import duckdb_connect
from ..problem_list import MAX_REPORTED_IDS
from ..repositories.alignment_definition import fetch_alignment_definition_by_idx
from ..repositories.assembly import (
    classify_denovo_arm_cohort,
    count_assembly_membership_without_genome,
)
from ..repositories.block import list_incomplete_alignment_samples
from ..repositories.processing import fetch_processing_by_idx
from ._upload import (
    _submission_bad_input,
    _submission_dp_fetch_failure,
)


def _refuse_deprecated_alignment(row: asyncpg.Record) -> None:
    """Refuse (bad submission input) a deprecated alignment, from its
    `alignment_definition` row. A plain status read: the callers act on the row after
    the check, under no lock, so a `FOR SHARE` held only for the check would buy
    nothing."""
    if row["status"] == AlignmentDefinitionStatus.DEPRECATED.value:
        raise _submission_bad_input(
            f"alignment {row['alignment_idx']} is deprecated: {row['deprecation_reason']}"
        )


# The genome-map Parquet the compute job consumes as an input (feature_idx ->
# genome_idx for the whole reference), staged by _resolve_feature_table_bindings.
GENOME_MAP_PATH_BINDING = "genome_map_path"


# The de novo genome-map Parquet, staged beside the reference one for a combined
# table. A separate binding rather than a wider file: the two maps have different
# shapes (this one carries `prep_sample_idx`), and a job holding one path could not
# tell a reference-only ticket from a combined one.
DENOVO_GENOME_MAP_PATH_BINDING = "denovo_genome_map_path"

# The assembly run the de novo arm aligned against, bound as a SCALAR beside that
# map — a scalar cannot ride `inputs:`, so the step declares it under `params:` the
# way `mask_idx` is declared. Derived here rather than taken as a context key: it is
# in the de novo alignment's own hashed params, so a caller cannot name a run the
# alignment did not use.
DENOVO_PROCESSING_IDX_BINDING = "denovo_processing_idx"

# The de novo arm's per-genome quality Parquet: one row per genome of the run,
# carrying the CheckM scores of the subject that genome was minted from. A superset
# of the map's genomes rather than exactly them — `fetch_denovo_genome_quality`
# says when the two can differ and why the extra rows are inert.
#
# A THIRD file rather than more columns on the de novo map, because that map's row
# set is shared verbatim with the REST genome map (`GET /assembly/.../genome-map`),
# so widening it would either change that response or fork the shared SQL. The
# shapes differ anyway: the map is per CONTIG and this is per GENOME.
DENOVO_GENOME_QUALITY_PATH_BINDING = "denovo_genome_quality_path"


async def _validate_denovo_arm(
    pool: asyncpg.Pool,
    *,
    denovo_alignment_idx: int,
    reference_alignment_params: dict[str, Any],
    prep_sample_idx: list[int],
) -> int:
    """Validate the de novo alignment and its cohort, returning the assembly run's
    ``processing_idx``.

    Two of the three checks are ``denovo_alignment_processing_idx``, shared with the
    client-side driver so the rule about which two runs may be paired has one
    definition. The third — the per-sample arm gate below — is the whole reason this
    function is not ``list_incomplete_alignment_samples`` again.
    """
    row = await fetch_alignment_definition_by_idx(pool, denovo_alignment_idx)
    if row is None:
        raise _submission_bad_input(f"alignment {denovo_alignment_idx} not found")
    _refuse_deprecated_alignment(row)
    params = row["params"]
    if isinstance(params, str):
        params = json.loads(params)
    try:
        processing_idx = denovo_alignment_processing_idx(
            denovo_alignment_idx=denovo_alignment_idx,
            denovo_params=params,
            reference_params=reference_alignment_params,
        )
    except ValueError as exc:
        raise _submission_bad_input(str(exc)) from exc

    await _refuse_deprecated_assembly(pool, processing_idx=processing_idx)
    await _apply_arm_gate(
        pool,
        denovo_alignment_idx=denovo_alignment_idx,
        processing_idx=processing_idx,
        prep_sample_idx=prep_sample_idx,
    )
    return processing_idx


async def _refuse_deprecated_assembly(pool: asyncpg.Pool, *, processing_idx: int) -> None:
    """Refuse a deprecated assembly run as a de novo arm, naming its replacement.

    Nothing else on the feature-table path refuses one — the assembly mint has its own
    check (`runner/_processing.py`), but a combined table names a run that was minted
    long before. `denovo_assembly_deprecation_error` is the wording, shared with the
    client recipe.

    The row is fetched rather than derived: `processing_idx` comes out of the de novo
    alignment's hashed params, which carry no lifecycle. A missing row is fail-loud
    rather than a real state — withdrawal here is deprecation, not deletion.
    """
    row = await fetch_processing_by_idx(pool, processing_idx)
    if row is None:
        raise _submission_bad_input(f"assembly run {processing_idx} not found")
    message = denovo_assembly_deprecation_error(
        processing_idx=processing_idx,
        status=row["status"],
        superseded_by=row["superseded_by"],
    )
    if message is not None:
        raise _submission_bad_input(message)


async def _apply_arm_gate(
    pool: asyncpg.Pool,
    *,
    denovo_alignment_idx: int,
    processing_idx: int,
    prep_sample_idx: list[int],
) -> None:
    """Decide, per prep_sample, whether the de novo arm is expected — and refuse the
    submission if any prep_sample's two gates disagree about that.

    **The assembly gate is what disambiguates a missing de novo alignment row.**
    ``list_incomplete_alignment_samples`` treats absence as incomplete, which is
    right for the reference arm and wrong here: a prep_sample that assembled nothing
    never gets a de novo ``alignment_sample`` row, and refusing the cohort for it
    would contradict the design's own rule that a combined table degrades
    gracefully to plain reference alignment rather than erroring. But loosening it
    to "no row → skip this prep_sample" is worse, because absence is then ambiguous
    between *legitimately nothing to assemble* and *the de novo alignment has not
    run yet* — and the second silently returns a reference-only answer for a
    prep_sample
    that should have had both arms.

    So the assembly gate decides which absence is which. Its five states and what
    each means are the canonical statement on
    ``repositories.assembly.fetch_assembly_sample_state``; what is decided HERE is
    only which of them is fatal to the cohort and which degrades one prep_sample to
    reference-only:

    * ``no_data`` — nothing was assembled, so no de novo arm is expected and this
      prep_sample is reference-only. The one graceful path.
    * ``completed`` — contigs exist, so a de novo alignment row is REQUIRED.
      Absent or ``pending`` is the silent-wrong-answer case and is refused.
    * ``invalidated`` — the contigs are withdrawn.
    * ``pending`` — the assembly is still running, so the answer would change
      underneath the table.
    * absent — the run never reached this prep_sample, which is not the same as its
      having had nothing to assemble.

    The last three are refusals whatever the alignment gate says, because none of
    them is a state a table may be built over.
    """
    cohort = await classify_denovo_arm_cohort(
        pool, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
    )
    expected, unusable = cohort.expected, cohort.unusable
    if unusable:
        listed = sorted(unusable.items())[:MAX_REPORTED_IDS]
        raise _submission_bad_input(
            f"assembly run {processing_idx}: {len(unusable)} of {len(prep_sample_idx)} "
            f"prep_sample(s) are neither 'completed' nor 'no_data' in assembly_sample, "
            f"so a combined table cannot be built over them — a run that is still going, "
            f"withdrawn, or never reached this prep_sample is not an assembly that "
            f"produced nothing: {listed}"
        )

    incomplete = await list_incomplete_alignment_samples(pool, denovo_alignment_idx, expected)
    if incomplete:
        raise _submission_bad_input(
            f"de novo alignment {denovo_alignment_idx}: {len(incomplete)} of "
            f"{len(expected)} assembled prep_sample(s) are not completed "
            f"(alignment_sample). These prep_samples have contigs, so leaving them out of "
            f"the de novo arm would answer reference-only for a prep_sample that "
            f"should have had both arms: {incomplete[:MAX_REPORTED_IDS]}"
        )


def _write_denovo_genome_quality(table: pa.Table, out_path: Path) -> None:
    """Write `join_denovo_genome_quality`'s table to `out_path`. A half-written file is
    removed, for the reason `_resolve_qc_adapters` unlinks its own: the next resume
    rebinds this path without rewriting it."""
    out_sql = validate_parquet_path(out_path)
    with duckdb_connect() as con:
        # `PARQUET_OPTS_INTERMEDIATE` requires this (its own comment says why);
        # safe here because nothing reads this file in row order.
        con.execute("SET preserve_insertion_order=false")
        con.register("genome_quality", table)
        success = False
        try:
            con.execute(
                f"COPY (SELECT * FROM genome_quality) TO '{out_sql}' ({PARQUET_OPTS_INTERMEDIATE})"
            )
            success = True
        finally:
            if not success:
                out_path.unlink(missing_ok=True)


async def _stage_denovo_genome_quality(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: list[int],
    processing_idx: int,
    workspace: Path,
    data_plane_url: str,
    signing_key: bytes,
) -> Path:
    """Stage the de novo arm's per-genome CheckM scores as a workspace Parquet,
    through `fetch_denovo_genome_quality`, after the map export. A run with unscored
    genomes is refused and no file is written: a refused submission must not leave a
    Parquet behind that no binding points at and nothing cleans up.

    `_refuse_deprecated_assembly` turns away a run at a version that predates scoring
    every class only because an operator deprecated it; one left active would still
    reach the unscored refusal, which `unscored_genome_detail` describes.
    """
    try:
        quality = await fetch_denovo_genome_quality(
            pool,
            prep_sample_idx=prep_sample_idx,
            processing_idx=processing_idx,
            data_plane_url=data_plane_url,
            signing_key=signing_key,
        )
    except BinQualityFetchError as exc:
        raise _submission_dp_fetch_failure(str(exc), exc.__cause__) from exc
    if quality.unscored:
        raise _submission_bad_input(
            unscored_genome_detail(
                quality.unscored,
                quality.keyless_rows,
                processing_idx=processing_idx,
                max_reported=MAX_REPORTED_IDS,
            )
        )
    quality_path = workspace / "denovo_genome_quality.parquet"
    await asyncio.to_thread(_write_denovo_genome_quality, quality.table, quality_path)
    return quality_path


async def _resolve_feature_table_bindings(
    pool: asyncpg.Pool,
    *,
    action_context: dict[str, Any],
    reference_idx: int,
    workspace: Path,
    data_plane_url: str,
    signing_key: bytes,
) -> dict[str, Any]:
    """Validate the cohort + reference and stage the feature->genome map.

    Returns ``{GENOME_MAP_PATH_BINDING: <parquet path>}`` for a reference-only
    ticket, plus ``DENOVO_GENOME_MAP_PATH_BINDING``,
    ``DENOVO_GENOME_QUALITY_PATH_BINDING`` and ``DENOVO_PROCESSING_IDX_BINDING``
    when the context asks for the de novo arm. Those three are bound together or
    not at all, which is what lets the job refuse a partial binding. Raises a
    SUBMISSION-attributed BackendFailure (BAD_INPUT) on any bad input so it lands
    in ``run_workflow``'s outer FAILED handler, like the other pre-loop resolvers.

    ``data_plane_url`` / ``signing_key`` are used only by the de novo arm; a
    reference-only ticket never touches them.
    """
    try:
        alignment_idx, prep_sample_idx = parse_feature_table_scope(action_context)
        denovo_alignment_idx = parse_feature_table_denovo(action_context)
    except ValueError as exc:
        raise _submission_bad_input(str(exc)) from exc

    row = await fetch_alignment_definition_by_idx(pool, alignment_idx)
    if row is None:
        raise _submission_bad_input(f"alignment {alignment_idx} not found")
    _refuse_deprecated_alignment(row)
    params = row["params"]
    if isinstance(params, str):
        params = json.loads(params)
    align_reference_idx = params.get("reference_idx") if isinstance(params, dict) else None
    if align_reference_idx != reference_idx:
        raise _submission_bad_input(
            f"alignment {alignment_idx} targets reference {align_reference_idx}, but the "
            f"work ticket is scoped to reference {reference_idx}"
        )

    incomplete = await list_incomplete_alignment_samples(pool, alignment_idx, prep_sample_idx)
    if incomplete:
        raise _submission_bad_input(
            f"alignment {alignment_idx}: {len(incomplete)} of {len(prep_sample_idx)} "
            f"prep_sample(s) are not completed (alignment_sample) — cannot build a "
            f"feature table over an incomplete cohort: {incomplete[:MAX_REPORTED_IDS]}"
        )

    workspace.mkdir(parents=True, exist_ok=True)
    genome_map_path = workspace / "feature_genome_map.parquet"
    await export_member_genome(pool, reference_idx, genome_map_path)
    bindings: dict[str, Any] = {GENOME_MAP_PATH_BINDING: genome_map_path}

    if denovo_alignment_idx is None:
        return bindings

    processing_idx = await _validate_denovo_arm(
        pool,
        denovo_alignment_idx=denovo_alignment_idx,
        reference_alignment_params=params,
        prep_sample_idx=prep_sample_idx,
    )
    # The map is refused rather than silently short when any of the run's
    # memberships has no genome, for the reason
    # `count_assembly_membership_without_genome` gives: the omission does not show
    # up as missing rows, it shows up as those genomes covering more of a shorter
    # length than they really do.
    unminted = await count_assembly_membership_without_genome(
        pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    if unminted:
        listed = sorted(unminted.items())[:MAX_REPORTED_IDS]
        raise _submission_bad_input(
            f"{len(unminted)} prep_sample(s) of assembly run {processing_idx} have "
            f"membership rows with no genome_idx, so the de novo map would omit their "
            f"contigs and shorten their genomes' length denominators. An operator has "
            f"to run the assembly-genome backfill on the host before this run can be "
            f"used as a de novo arm; `qiita-admin` is host-side and reads "
            f"DATABASE_URL, so a submitter cannot run it: {listed}"
        )

    denovo_map_path = workspace / "denovo_genome_map.parquet"
    await export_assembly_member_genome(
        pool,
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        out_path=denovo_map_path,
    )
    bindings[DENOVO_GENOME_MAP_PATH_BINDING] = denovo_map_path
    bindings[DENOVO_PROCESSING_IDX_BINDING] = processing_idx
    bindings[DENOVO_GENOME_QUALITY_PATH_BINDING] = await _stage_denovo_genome_quality(
        pool,
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        workspace=workspace,
        data_plane_url=data_plane_url,
        signing_key=signing_key,
    )
    return bindings
