"""The de novo arm's per-genome CheckM scores: one assembly run's `bin_quality` rows
joined onto the genomes minted from the subjects they score.

One fetch and one refusal for every reader of the scores, so every feature table
that gates the de novo arm gates it on the same rows.

Two sources, joined here because neither store holds both halves: the scores are
`bin_quality` in DuckLake, keyed by the subject CheckM scored; `genome_idx` is a
Postgres column (`fetch_assembly_genome_subject` carries that).
"""

import asyncio

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as pq
from qiita_common.assembly_constants import (
    BIN_QUALITY_SCORE_COLUMNS,
    BIN_QUALITY_SUBJECT_KEY,
    BIN_QUALITY_TABLE,
)
from qiita_common.flight_stream import read_all_counted

from .auth.tickets import run_signed_flight_call, sign_ticket
from .feature_table import MAX_REPORTED_IDS
from .miint import duckdb_connect
from .repositories.assembly import fetch_assembly_genome_subject

# The subject relation the quality join drives from: the shared subject key plus the
# genome it bridges to. The types come from `BIN_QUALITY_SUBJECT_KEY`'s own `_idx`
# rule rather than a table spelled here, so this cannot say string where the DDL pin
# says BIGINT — a disagreement that would bind through an implicit cast and match
# nothing, which is the failure the pin exists to catch one layer up.
_SUBJECT_COLUMNS = (*BIN_QUALITY_SUBJECT_KEY, "genome_idx")
_SUBJECT_ARROW_TYPES = {
    col: (pa.int64() if col.endswith("_idx") else pa.string()) for col in _SUBJECT_COLUMNS
}


class BinQualityFetchError(Exception):
    """The data-plane read of `bin_quality` failed; the cause is chained."""


def do_get_bin_quality(data_plane_url: str, ticket_bytes: bytes) -> pa.Table:
    """Synchronous Flight DoGet of one assembly run's per-subject quality rows —
    runs in a thread executor (pyarrow.flight is sync). A module function so tests
    patch this attribute.

    `read_all()` where the taxonomy export streams: that one is a row per feature of
    a GG2-scale reference, this one a row per assembled subject. Measured on the
    deploy 2026-09-04 — the whole lake's `bin_quality` is 23,027 rows / ~2.2 MB
    across four runs, and the largest single run is 9,030. A cohort is a subset of
    one run, so this fits in memory by a wide margin.

    The ticket scopes to a run and cannot narrow by `kind` (not a filterable column),
    so the UNBINNED rows the join later drops arrive too. That is 5.6% of the table —
    799 rows on the largest run — so narrowing it would buy nothing.
    """
    with flight.FlightClient(data_plane_url) as client:
        return read_all_counted(client, ticket_bytes, name="bin_quality")


def join_denovo_genome_quality(
    subjects: list[asyncpg.Record], quality: pa.Table
) -> tuple[pa.Table, dict[int, int]]:
    """Join the quality rows onto the run's subject->genome bridge, returning
    `(prep_sample_idx, genome_idx)` plus `BIN_QUALITY_SCORE_COLUMNS`, one row per
    subject the bridge names, and the per-prep_sample count of subjects the join left
    unscored. The table is complete only when that count is empty.

    **LEFT from the subject side, and the count of what it left NULL is returned.**
    The join is what makes an unscored subject visible at all: an inner join would
    drop it, leaving nothing to count and nothing to refuse. On an empty count every
    genome the map admits has a row in the table.

    **The join carries `prep_sample_idx` because `bin_id` is only unique within a
    prep_sample.** It is a refined bin's FASTA stem for a MAG and the assembler's
    contig id for an LCG, and both restart per prep_sample — every one of them has a
    `bin.1`, and contig ids collide the same way — so without that term one
    prep_sample's scores land on its neighbor's genome. (A different reason from the
    one `reconcile.denovo_map_join` gives for its own prep_sample term: that one is
    about a content-addressed `feature_idx`, which does not apply to a key made of
    names.)

    **One quality row per subject is assumed, not enforced.** Two rows for one
    `BIN_QUALITY_SUBJECT_KEY` would fan this join out to two rows for one genome,
    silently. The upstream writer joins CheckM's lineage and qa tables on their Bin Id
    column and LEFT-joins DAS_Tool's summary, so a duplicate key in any of the three
    would reach here. None ever has: on the deploy 2026-09-04 the lake held 23,027
    `bin_quality` rows under 23,027 distinct subject keys across every run. That is
    evidence the tools do not duplicate in practice, not a proof they cannot, which is
    why this stays an assumption — but a `DISTINCT` here would hide such a load rather
    than fix it.
    """
    scores = ", ".join(f"q.{c}" for c in BIN_QUALITY_SCORE_COLUMNS)
    on = " AND ".join(f"q.{c} = s.{c}" for c in BIN_QUALITY_SUBJECT_KEY)
    missing = " OR ".join(f"{c} IS NULL" for c in BIN_QUALITY_SCORE_COLUMNS)
    # Both the ON clause above and this relation's key columns come from the one
    # constant: a member added to it must appear on both sides of the join, and
    # spelling them here by hand would instead bind `q.<new> = s.<new>` against a
    # relation that has no such column.
    subject_table = pa.table(
        {
            col: pa.array([r[col] for r in subjects], _SUBJECT_ARROW_TYPES[col])
            for col in _SUBJECT_COLUMNS
        }
    )
    with duckdb_connect() as con:
        con.register("assembly_subject", subject_table)
        con.register("bin_quality_stream", quality)
        # Staged once, and both readers below select from it, so the count and the
        # table describe the same rows by construction.
        con.execute(
            f"CREATE TEMP TABLE subject_quality AS"
            f" SELECT s.prep_sample_idx, s.genome_idx, {scores}"
            f" FROM assembly_subject s"
            f" LEFT JOIN bin_quality_stream q ON {on}"
        )
        unscored = {
            row[0]: row[1]
            for row in con.execute(
                f"SELECT prep_sample_idx, count(*) FROM subject_quality"
                f" WHERE {missing} GROUP BY prep_sample_idx"
            ).fetchall()
        }
        table = con.sql("SELECT * FROM subject_quality").to_arrow_table()
    return table, unscored


async def fetch_denovo_genome_quality(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: list[int],
    processing_idx: int,
    data_plane_url: str,
    signing_key: bytes,
) -> tuple[pa.Table, dict[int, int]]:
    """Read one assembly run's subjects for `prep_sample_idx` and their `bin_quality`
    rows, and return `join_denovo_genome_quality` over them. A failed data-plane read
    raises `BinQualityFetchError`, which each caller reports in its own error type.

    The ticket is signed in-process rather than through a route, so one stream
    carries a whole cohort. The join runs on a worker thread.

    **Read the run's genome map before calling this.** Nothing deletes from
    `qiita.assembly_membership` or `qiita.genome` on any production path, so the two
    reads can only diverge by ADDING a subject between them, which leaves this side a
    superset of the map's genomes, never a subset. A quality row for a genome the map
    omits is inert (nothing joins it); a mapped genome missing from here would not be.

    **Call it only for a run whose `qiita.assembly_sample` row reads `completed`.**
    The workflow mints a run's genomes before registering its `bin_quality` rows
    (`write-assembly-membership` runs several steps ahead of `register-files`), and
    `finalize-assembly-sample` writes `completed` last, after `register-files`. So a
    completed run has its lake rows registered, and an unscored genome means CheckM
    did not score it rather than a load still in flight.
    """
    subjects = await fetch_assembly_genome_subject(
        pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    try:
        quality = await run_signed_flight_call(
            lambda: sign_ticket(
                table=BIN_QUALITY_TABLE,
                filter={
                    "prep_sample_idx": prep_sample_idx,
                    "processing_idx": [processing_idx],
                },
                secret=signing_key,
            ),
            lambda ticket: do_get_bin_quality(data_plane_url, ticket),
        )
    except Exception as exc:
        raise BinQualityFetchError(
            f"could not fetch bin_quality for assembly run {processing_idx} from the "
            f"data plane: {type(exc).__name__}: {exc}"
        ) from exc
    return await asyncio.to_thread(join_denovo_genome_quality, subjects, quality)


def genome_quality_parquet(table: pa.Table) -> bytes:
    """`table` as a Parquet body without its `prep_sample_idx` column, which a
    one-run route carries in its path. Run it off the event loop."""
    sink = pa.BufferOutputStream()
    pq.write_table(table.drop_columns(["prep_sample_idx"]), sink)
    return sink.getvalue().to_pybytes()


def unscored_genome_detail(unscored: dict[int, int], *, processing_idx: int) -> str:
    """The refusal for a run whose MAG/LCG subjects lack a CheckM score.

    Refused rather than served: the gate's predicate is the positive form, so a
    genome with no usable score is excluded at every bound including the most
    permissive one, and the omission shows up as a class missing from the table
    rather than as an error.

    `checkm.sh` scored only the refined bins until circular genomes were added on
    2026-09-01, while membership wrote every class, so a run at a version predating
    that carries MAG/LCG subjects with no `bin_quality` row. Every enabled version
    now scores all three classes. UNBINNED, whose quality rows are a subset of its
    memberships (`1.0.1.yaml`), cannot trip this: `fetch_assembly_genome_subject`
    admits MAG/LCG.
    """
    listed = sorted(unscored.items())[:MAX_REPORTED_IDS]
    return (
        f"{len(unscored)} prep_sample(s) of assembly run {processing_idx} have "
        f"MAG/LCG subjects with no usable CheckM score, so a "
        f"completeness/contamination gate would drop those genomes without "
        f"reporting them. CheckM runs only as a step of the assembly workflow, so "
        f"nothing scores an existing run's bins: use the superseding run if there "
        f"is one, or assemble again at the enabled version: {listed}"
    )
