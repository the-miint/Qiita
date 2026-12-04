"""The de novo arm's per-genome CheckM scores: one assembly run's `bin_quality` rows
matched to the genomes its genome map admits.

One fetch and one refusal for every reader of the scores, so every feature table
that gates the de novo arm gates it on the same rows.

The genomes come from Postgres (`fetch_assembly_run_genome`) and the scores from
the lake; `bin_quality.genome_idx` is the key between them.
"""

import asyncio
from typing import NamedTuple

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as pq
from qiita_common.assembly_constants import (
    BIN_QUALITY_GENOME_KEY,
    BIN_QUALITY_SCORE_COLUMNS,
    BIN_QUALITY_TABLE,
)
from qiita_common.flight_stream import read_all_counted

from .auth.tickets import run_signed_flight_call, sign_ticket
from .miint import duckdb_connect
from .problem_list import MAX_REPORTED_IDS
from .repositories.assembly import fetch_assembly_run_genome


class DenovoGenomeQuality(NamedTuple):
    """`join_denovo_genome_quality`'s answer. `table` is complete only when
    `unscored` is empty."""

    # `(prep_sample_idx, genome_idx)` plus `BIN_QUALITY_SCORE_COLUMNS`, one row per
    # genome of the run.
    table: pa.Table
    # Per prep_sample, how many of its genomes have no usable score.
    unscored: dict[int, int]
    # The run's `bin_quality` rows with no `genome_idx`, which match no genome.
    keyless_rows: int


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
    genomes: list[asyncpg.Record], quality: pa.Table
) -> DenovoGenomeQuality:
    """Match the run's `bin_quality` rows to its `(prep_sample_idx, genome_idx)`
    `genomes` on `BIN_QUALITY_GENOME_KEY`.

    **LEFT from the genome side, and the count of what it left NULL is returned.**
    The join is what makes an unscored genome visible at all: an inner join would
    drop it, leaving nothing to count and nothing to refuse. A quality row with a
    NULL key matches nothing: the genome it scored is left unmatched and counted
    unscored, and the row is counted in `keyless_rows`. UNBINNED rows carry a key
    and match no MAG/LCG genome.

    **One quality row per genome is assumed, not enforced.** Two rows for one
    `genome_idx` would fan this join out to two rows for one genome, silently.
    `assembly_load` names each row's genome from the `(kind, bin_id)` subject it
    scores, and the upstream writer joins CheckM's lineage and qa tables on their
    Bin Id column and LEFT-joins DAS_Tool's summary, so a duplicate subject in any
    of the three would reach here. None ever has: on the deploy 2026-09-04 the lake
    held 23,027 `bin_quality` rows under 23,027 distinct subject keys across every
    run. That is evidence the tools do not duplicate in practice, not a proof they
    cannot, which is why this stays an assumption — but a `DISTINCT` here would hide
    such a load rather than fix it.
    """
    key = BIN_QUALITY_GENOME_KEY
    scores = ", ".join(f"q.{c}" for c in BIN_QUALITY_SCORE_COLUMNS)
    missing = " OR ".join(f"{c} IS NULL" for c in BIN_QUALITY_SCORE_COLUMNS)
    genome_table = pa.table(
        {
            "prep_sample_idx": pa.array([r["prep_sample_idx"] for r in genomes], pa.int64()),
            key: pa.array([r["genome_idx"] for r in genomes], pa.int64()),
        }
    )
    with duckdb_connect() as con:
        con.register("run_genome", genome_table)
        con.register("bin_quality_stream", quality)
        # Staged once, and both readers below select from it, so the count and the
        # table describe the same rows by construction.
        con.execute(
            f"CREATE TEMP TABLE genome_quality AS"
            f" SELECT g.prep_sample_idx, g.{key}, {scores}"
            f" FROM run_genome g"
            f" LEFT JOIN bin_quality_stream q ON q.{key} = g.{key}"
        )
        unscored = {
            row[0]: row[1]
            for row in con.execute(
                f"SELECT prep_sample_idx, count(*) FROM genome_quality"
                f" WHERE {missing} GROUP BY prep_sample_idx"
            ).fetchall()
        }
        [(keyless_rows,)] = con.execute(
            f"SELECT count(*) FROM bin_quality_stream WHERE {key} IS NULL"
        ).fetchall()
        table = con.sql("SELECT * FROM genome_quality").to_arrow_table()
    return DenovoGenomeQuality(table, unscored, keyless_rows)


async def fetch_denovo_genome_quality(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: list[int],
    processing_idx: int,
    data_plane_url: str,
    signing_key: bytes,
) -> DenovoGenomeQuality:
    """Read one assembly run's genomes for `prep_sample_idx` and their `bin_quality`
    rows, and return `join_denovo_genome_quality` over them. A failed data-plane read
    raises `BinQualityFetchError`, which each caller reports in its own error type.

    The ticket is signed in-process rather than through a route, so one stream
    carries a whole cohort. The join runs on a worker thread.

    **Read the run's genome map before calling this.** Nothing deletes from
    `qiita.assembly_membership` or `qiita.genome` on any production path, so the two
    reads can only diverge by ADDING a genome between them, which leaves this side a
    superset of the map's genomes, never a subset. A quality row for a genome the map
    omits is inert (nothing joins it); a mapped genome missing from here would not be.

    **Call it only for a run whose `qiita.assembly_sample` row reads `completed`.**
    The workflow mints a run's genomes before registering its `bin_quality` rows
    (`write-assembly-membership` runs several steps ahead of `register-files`), and
    `finalize-assembly-sample` writes `completed` last, after `register-files`. So a
    completed run has its lake rows registered, and an unscored genome means CheckM
    did not score it rather than a load still in flight.
    """
    genomes = await fetch_assembly_run_genome(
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
    return await asyncio.to_thread(join_denovo_genome_quality, genomes, quality)


def genome_quality_parquet(table: pa.Table) -> bytes:
    """`table` as a Parquet body without its `prep_sample_idx` column, which a
    one-run route carries in its path. Run it off the event loop."""
    sink = pa.BufferOutputStream()
    pq.write_table(table.drop_columns(["prep_sample_idx"]), sink)
    return sink.getvalue().to_pybytes()


def unscored_genome_detail(quality: DenovoGenomeQuality, *, processing_idx: int) -> str:
    """The refusal for a run whose MAG/LCG genomes lack a CheckM score.

    Refused rather than served: the gate's predicate is the positive form, so a
    genome with no usable score is excluded at every bound including the most
    permissive one, and the omission shows up as a class missing from the table
    rather than as an error.

    Two causes, which one run can carry together, so the message names the
    backfill whenever the rows show keyless ones and the rerun always:

    * **Rows with no `genome_idx`.** `bin_quality` gained the column after runs had
      been loaded; `qiita-admin backfill assembly-gene-call`, which an operator runs on
      the host, rewrites such a run's rows with it. It skips a deprecated run and
      lists as residue one whose step outputs are gone, and either keeps its keyless
      rows. The keyless rows cannot say which genome each scored, so the message does
      not split the count.
    * **No row at all.** `checkm.sh` scored only the refined bins until circular
      genomes were added on 2026-09-01, while membership wrote every class, so a run
      at a version predating that carries MAG/LCG genomes with no `bin_quality` row.
      Every enabled version now scores all three classes.
    """
    listed = sorted(quality.unscored.items())[:MAX_REPORTED_IDS]
    message = (
        f"{len(quality.unscored)} prep_sample(s) of assembly run {processing_idx} have "
        f"MAG/LCG genomes with no usable CheckM score, so a "
        f"completeness/contamination gate would drop those genomes without "
        f"reporting them: {listed}."
    )
    if quality.keyless_rows:
        message += (
            f" {quality.keyless_rows} of the run's CheckM rows were loaded before each "
            f"row recorded its genome. An operator can rewrite them by running the "
            f"assembly-gene-call backfill on the host (`qiita-admin` is host-side, so "
            f"it is not something this caller can run); a deprecated run, or one whose "
            f"step outputs are gone, keeps them. A genome still unscored after the "
            f"backfill was not scored by CheckM."
        )
    return message + (
        " CheckM runs only as a step of the assembly workflow, so nothing scores an "
        "existing run's bins: use the superseding run if there is one, or assemble "
        "again at the enabled version."
    )
