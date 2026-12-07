"""The de novo arm's per-genome CheckM scores: one assembly run's `bin_quality` rows
matched to the genomes its genome map admits.

The server-side resolver's fetch. The client build streams the same rows over Flight
and matches them with the same SQL and refusal (`qiita_common.analytic`'s
`genome_quality_*_sql` and `unscored_genome_detail`), so both builds gate the de novo
arm on the same rows.

The genomes come from Postgres (`fetch_assembly_run_genome`) and the scores from
the lake; `bin_quality.genome_idx` is the key between them.
"""

import asyncio
from typing import NamedTuple

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight
from qiita_common.analytic import (
    genome_quality_join_sql,
    genome_quality_keyless_sql,
    genome_quality_unscored_sql,
)
from qiita_common.assembly_constants import BIN_QUALITY_GENOME_KEY, BIN_QUALITY_TABLE
from qiita_common.flight_stream import read_all_counted

from .auth.tickets import run_signed_flight_call, sign_ticket
from .miint import duckdb_connect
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
    genome_table = pa.table(
        {
            "prep_sample_idx": pa.array([r["prep_sample_idx"] for r in genomes], pa.int64()),
            BIN_QUALITY_GENOME_KEY: pa.array([r["genome_idx"] for r in genomes], pa.int64()),
        }
    )
    with duckdb_connect() as con:
        con.register("run_genome", genome_table)
        con.register("bin_quality_stream", quality)
        # Staged once, and both readers below select from it, so the count and the
        # table describe the same rows by construction.
        con.execute(
            "CREATE TEMP TABLE genome_quality AS "
            + genome_quality_join_sql("run_genome", "bin_quality_stream")
        )
        unscored = dict(con.execute(genome_quality_unscored_sql("genome_quality")).fetchall())
        [(keyless_rows,)] = con.execute(genome_quality_keyless_sql("bin_quality_stream")).fetchall()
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
