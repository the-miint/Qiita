"""Data-plane DoGet stream helpers for native jobs.

The two-step path a native job uses to pull rows from the data plane over Arrow
Flight instead of reading staging Parquet — a reference build job pulling a
shard's sequences, the feature-table job pulling an alignment slice / the
per-feature lengths, or a read consumer pulling a block's reads (per-block) or one
sample's masked reads (per-sample):

1. a `fetch_*_doget_ticket` call — a CO→CP call (compute service-account PAT) to a
   mint route, returning a signed, scoped DoGet ticket. Runs at job RUNTIME (not
   delivered at submit) because tickets have a short TTL and a job can run long
   after submit.
2. `open_doget_stream` — a CO→DP Arrow Flight DoGet against `data_plane_url`,
   streaming the ticket's rows into a DuckDB relation the caller reads from.

`_open_ticket_stream` composes the two (mint then stream) for the public
`open_*_stream` seams below; those differ only in their mint call.

Lives outside `jobs/` deliberately: the boot scan validates every `jobs/` module
as a native-job contract (exactly `Inputs` + `execute`), and these are shared
helpers, not a job. `pyarrow.flight` is imported inline (matches every other
Flight caller — the CP runner and the admin CLI — and keeps it off the module
import path for jobs that never stream).
"""

from __future__ import annotations

import base64
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING

import httpx
from qiita_common.analytic import LENGTH_COLUMNS
from qiita_common.api_paths import (
    URL_ALIGNMENT_DOGET,
    URL_ASSEMBLY_DOGET,
    URL_READ_DOGET,
    URL_READ_MASKED_DOGET,
    URL_REFERENCE_DOGET,
    URL_REFERENCE_GENOME_MAP_DOGET,
)
from qiita_common.assembly_constants import (
    ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
    ASSEMBLED_SEQUENCE_TABLE,
)
from qiita_common.duckdb_relation import registered
from qiita_common.flight_constants import REFERENCE_SEQUENCES_TABLE
from qiita_common.flight_stream import counted_doget
from qiita_common.models.reference import ReferenceGenomeMapTicketResponse
from qiita_common.taxonomy import TAXONOMY_SOURCE_TABLE

from .config import get_settings
from .cp_client import make_cp_client
from .cp_retry import (
    CP_RETRY_MAX_ATTEMPTS,
    ControlPlaneCallFailed,
    classify_cp_error,
    cp_call_with_retry,
    is_transient_cp_error,
)

# Acero (pyarrow's C++ compute engine) warns on every Flight-sourced Arrow
# buffer whose base address is not 64-byte aligned. The misalignment is
# introduced by gRPC transport buffers on the receive side — arrow-rs
# already writes IPC with alignment=64, so a producer-side fix is not
# possible. The warning is cosmetic (8-byte-aligned buffers are valid on
# all modern x86_64/ARM) but floods logs on every batch. Set the alignment
# handling policy to `ignore` to silence it; operators can override via the
# env var if they want the paranoid `reallocate` behavior.
os.environ.setdefault("ACERO_ALIGNMENT_HANDLING", "ignore")


if TYPE_CHECKING:
    import duckdb


async def fetch_reference_doget_ticket(
    *,
    http: httpx.AsyncClient,
    reference_idx: int,
    table: str,
    feature_idx: list[int] | None = None,
    columns: Sequence[str] | None = None,
) -> bytes:
    """POST /reference/{idx}/ticket/doget and return the raw signed ticket bytes.

    `http` is the authed httpx client (Bearer with the compute SA PAT,
    base_url = the CP) from `cp_client.make_cp_client()`. Mirrors
    `sequence_range.mint_sequence_range`'s transport shape.

    `feature_idx` scopes the ticket to a subset (a shard's roster); omit it
    (None) for a whole-reference ticket. An empty list is rejected by the CP
    (422) — pass None for whole-reference, never `[]`. `columns` projects the
    stream, for a table that takes a projection.

    The CP returns the ticket base64-encoded; this decodes it to the raw bytes
    `open_doget_stream` wraps in a `flight.Ticket`. Raises
    `httpx.HTTPStatusError` on any non-2xx (404 missing reference, 409 wrong
    status, 403 missing scope, 5xx) — the caller maps it to a BackendFailure.
    """
    body: dict[str, object] = {"table": table}
    if feature_idx is not None:
        body["feature_idx"] = feature_idx
    if columns is not None:
        body["columns"] = list(columns)
    resp = await http.post(
        URL_REFERENCE_DOGET.format(reference_idx=reference_idx),
        json=body,
    )
    resp.raise_for_status()
    return base64.b64decode(resp.json()["ticket"])


@contextmanager
def open_doget_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    data_plane_url: str,
    ticket_bytes: bytes,
    relation: str = "reference_chunks",
    require_drained: bool = False,
) -> Iterator[str]:
    """Stream a signed DoGet ticket into `conn` as `relation`.

    Ticket-generic: it wraps whatever table the signed ticket authorizes into an
    Arrow reader, so it backs every `open_*_stream` opener in this module. Yields the
    registered relation name; the caller runs its reassembly/materialization query
    inside the `with` block (`SELECT feature_idx, string_agg(chunk_data, '' ORDER BY chunk_index)
    ...` for chunks; a plain `CREATE TABLE ... AS SELECT` for the flat
    alignment/metadata tables). The Arrow stream is pulled lazily by DuckDB as the
    query scans `relation`, so rows are never buffered in Python — the whole point of
    streaming rather than the CP runner's `read_all()` buffer form.

    The FlightClient and stream stay open for the body's duration (they back the
    lazily-consumed reader); both are torn down and the relation unregistered on
    exit. `ticket_bytes` is the raw signed ticket from a `fetch_*_doget_ticket` call
    (already base64-decoded).

    The stream is checked against the data plane's count of its rows
    (`qiita_common.flight_stream.CountedStream`, which also says what
    `require_drained` adds).
    """
    import pyarrow.flight as flight  # noqa: PLC0415

    client = flight.FlightClient(data_plane_url)
    try:
        with (
            counted_doget(
                client, ticket_bytes, name=relation, require_drained=require_drained
            ) as reader,
            registered(conn, relation, reader),
        ):
            yield relation
    finally:
        client.close()


@asynccontextmanager
async def _open_ticket_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    mint: Callable[[httpx.AsyncClient], Awaitable[bytes]],
    relation: str,
    require_drained: bool = False,
) -> AsyncIterator[str]:
    """Compose the two seams every public opener shares: mint a signed DoGet ticket
    (CO→CP) then stream it (CO→DP Flight) into `conn` as `relation`.

    `mint` is called with an open, authed CP client and returns the raw signed ticket
    bytes — the only thing the openers differ in. The CP client is closed as soon as
    the ticket is minted (nothing in the body calls the CP); only the Flight
    client/stream stays open for the body's duration (pulled lazily by DuckDB as the
    body's query scans `relation`), torn down on exit. `data_plane_url` resolves from
    `get_settings()` (the lifespan-installed value on the service, the propagated
    `DATA_PLANE_URL` on a compute node).

    The mint is retried on a transient error (`cp_retry.cp_call_with_retry`); an HTTP
    or transport error that ends the retries raises `ControlPlaneCallFailed`,
    classified by `cp_retry.classify_cp_error`.
    """
    async with make_cp_client() as http:
        try:
            ticket = await cp_call_with_retry(lambda: mint(http))
        except (httpx.HTTPStatusError, httpx.TransportError) as exc:
            kind, detail = classify_cp_error(exc)
            tried = (
                f" on each of {CP_RETRY_MAX_ATTEMPTS} attempts, the last with"
                if is_transient_cp_error(exc)
                else " with"
            )
            raise ControlPlaneCallFailed(
                kind, f"minting a DoGet ticket for {relation!r} failed{tried} {detail}"
            ) from exc
    with open_doget_stream(
        conn,
        data_plane_url=get_settings().data_plane_url,
        ticket_bytes=ticket,
        relation=relation,
        require_drained=require_drained,
    ) as rel:
        yield rel


@asynccontextmanager
async def open_reference_chunk_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    feature_idx: list[int] | None,
    relation: str = "reference_chunks",
) -> AsyncIterator[str]:
    """Compose the two seams into one: mint a `feature_idx`-scoped DoGet
    ticket (CO→CP) and stream that roster's `reference_sequence_chunks` rows
    (CO→DP Flight) into `conn` as `relation`, yielding the registered relation
    name for the caller to reassemble from inside the `async with` body.

    This is the seam a shard builder imports and monkeypatches in tests. The
    underlying seams (`fetch_reference_doget_ticket`, `open_doget_stream`) stay
    separate — and the composition rides the shared `_open_ticket_stream` — so the
    integration test can bypass the CP hop and sign a ticket directly against the
    fixture data plane's HMAC secret, calling `open_doget_stream` itself.

    `feature_idx` scopes the ticket to a shard's roster; pass None only for a
    whole-reference stream (never `[]` — the CP rejects it).
    """

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_reference_doget_ticket(
            http=http,
            reference_idx=reference_idx,
            table="reference_sequence_chunks",
            feature_idx=feature_idx,
        )

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel


async def fetch_reference_genome_map_ticket(
    *, http: httpx.AsyncClient, reference_idx: int
) -> ReferenceGenomeMapTicketResponse:
    """POST /reference/{idx}/genome-map/doget: the ticket for the reference's
    `reference_genome_map` surface, with the pair count and checksum a reader checks
    the stream against (`qiita_common.genome_map`). Raises `httpx.HTTPStatusError` on
    a non-2xx."""
    resp = await http.post(URL_REFERENCE_GENOME_MAP_DOGET.format(reference_idx=reference_idx))
    resp.raise_for_status()
    return ReferenceGenomeMapTicketResponse.model_validate(resp.json())


@asynccontextmanager
async def open_reference_genome_map_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    relation: str = "reference_genome_map",
) -> AsyncIterator[tuple[str, ReferenceGenomeMapTicketResponse]]:
    """Stream the reference's `(feature_idx, genome_idx)` pairs into `conn` as
    `relation`, yielding it with the route's answer, whose pair count and checksum the
    caller checks what it read against (`qiita_common.genome_map.mismatch`)."""
    minted: list[ReferenceGenomeMapTicketResponse] = []

    async def _mint(http: httpx.AsyncClient) -> bytes:
        minted.append(
            await fetch_reference_genome_map_ticket(http=http, reference_idx=reference_idx)
        )
        return base64.b64decode(minted[-1].ticket)

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel, minted[-1]


@asynccontextmanager
async def _open_whole_reference_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    table: str,
    relation: str,
    columns: Sequence[str] | None = None,
) -> AsyncIterator[str]:
    """Mint a whole-reference (`feature_idx=None`) DoGet ticket for `table` (CO→CP),
    projected to `columns` when given, and stream its rows into `conn` as
    `relation`."""

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_reference_doget_ticket(
            http=http,
            reference_idx=reference_idx,
            table=table,
            feature_idx=None,
            columns=columns,
        )

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel


@asynccontextmanager
async def open_reference_phylogeny_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    relation: str = "reference_phylogeny",
) -> AsyncIterator[str]:
    """Mint a whole-reference `reference_phylogeny` DoGet ticket (CO→CP) and stream
    the reference's tree rows (`read_newick`'s shape plus `reference_idx` and
    `feature_idx`) into `conn` as `relation`."""
    async with _open_whole_reference_stream(
        conn, reference_idx=reference_idx, table="reference_phylogeny", relation=relation
    ) as rel:
        yield rel


@asynccontextmanager
async def open_reference_taxonomy_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    relation: str = "reference_taxonomy",
) -> AsyncIterator[str]:
    """Mint a whole-reference ticket for the reference's taxonomy (CO→CP) and stream
    its rows (`reference_taxonomy`'s shape) into `conn` as `relation`. Reads
    `TAXONOMY_SOURCE_TABLE`, which says why it is the exclusion-aware view."""
    async with _open_whole_reference_stream(
        conn, reference_idx=reference_idx, table=TAXONOMY_SOURCE_TABLE, relation=relation
    ) as rel:
        yield rel


async def fetch_read_doget_ticket(
    *,
    http: httpx.AsyncClient,
    work_ticket_idx: int,
) -> bytes:
    """POST /read/ticket/doget and return the raw signed ticket bytes.

    Like `fetch_alignment_doget_ticket`, the body carries ONLY
    ``work_ticket_idx``: the CP reads the block's ``(prep_sample_idx,
    sequence_idx sub-range)`` members from ``qiita.block_member`` and picks the
    selector — raw ``read_block`` for a read-mask block, mask-scoped
    ``read_masked_block`` for an align block — from the ticket's
    ``action_context``, so a block's (potentially large) member list stays
    CP-side rather than on the wire. Called at job RUNTIME (short-TTL ticket; a
    SLURM queue can outlive a submit-time ticket).

    `http` is the authed httpx client (Bearer with the compute SA PAT, base_url =
    the CP) from `cp_client.make_cp_client()`. The CP returns the ticket
    base64-encoded; this decodes it to the raw bytes `open_doget_stream` wraps in
    a `flight.Ticket`. Raises `httpx.HTTPStatusError` on any non-2xx (404 missing
    ticket, 422 a non-block ticket / an empty block / an alignment_definition row
    removed mid-flight, 403 missing scope, 5xx) — the caller maps it to a BackendFailure.
    """
    resp = await http.post(URL_READ_DOGET, json={"work_ticket_idx": work_ticket_idx})
    resp.raise_for_status()
    return base64.b64decode(resp.json()["ticket"])


@asynccontextmanager
async def open_read_block_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    work_ticket_idx: int,
    relation: str = "block_reads",
) -> AsyncIterator[str]:
    """Mint a block-read DoGet ticket (CO→CP) and stream this block's reads
    (CO→DP Flight) into `conn` as `relation`, yielding the registered relation
    name for the caller to materialize from inside the `async with` body.

    The seam that replaces "the CP asks the data plane to COPY a reads.parquet
    onto shared scratch at submit time, then hands the job a path". The bytes and
    the column shape are identical — `prep_sample_idx, sequence_idx, read_id,
    sequence1, qual1, sequence2, qual2`, the data plane's shared
    `EXPORT_READ_COLUMNS` projection — only the transport changes. What that buys:
    the bulk read work happens at job runtime on a compute node (so it spreads
    across data-plane instances behind nginx) instead of as a synchronous burst on
    the CP's submit path, and the handoff no longer assumes a shared filesystem.

    Whether the stream carries RAW or host-depleted/QC-passed reads is decided
    CP-side from the work ticket, NOT by the caller — an align block gets masked
    reads, a read-mask block gets raw ones (see the CP's `block_read` module). A
    job therefore asks for "my block's reads" and cannot accidentally request the
    wrong kind.

    **Materialize, don't re-scan.** A Flight reader is consumed ONCE: a second scan
    of the registered name returns zero rows with no error. Callers that scan their
    reads more than once (align_sharded builds two relations over them) must
    `CREATE TABLE … AS SELECT` from `relation` inside the body, exactly as
    `estimate_feature_table` does with its alignment slice.

    An EMPTY stream is legitimate, not an error: a completed mask can carry 0
    passing reads (a blank/no-template control, or a fully host/QC-filtered
    sample), and a zero-row Arrow stream still carries its schema, so the caller
    materializes a valid empty table and runs to a clean no-op.

    Rides the shared `_open_ticket_stream`, so the CP client is closed as soon as
    the ticket is minted; only the Flight client/stream stays open for the body's
    duration. `data_plane_url` resolves from `get_settings()`.
    """

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_read_doget_ticket(http=http, work_ticket_idx=work_ticket_idx)

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel


async def fetch_read_masked_doget_ticket(
    *,
    http: httpx.AsyncClient,
    prep_sample_idx: int,
    mask_idx: int,
    columns: Sequence[str] | None = None,
) -> bytes:
    """POST /read-masked/ticket/doget and return the raw signed ticket bytes.

    Both identifiers are carried on the wire and both are required. That is the
    opposite of `fetch_read_doget_ticket` / `fetch_alignment_doget_ticket`, which
    send only `work_ticket_idx` to keep a large member list CP-side: a read_masked
    ticket's scope is exactly one `(prep_sample_idx, mask_idx)` pair, so there is no
    list that there would be a reason to keep off the wire, and the pair IS the data
    plane's `read_masked` macro arguments — which is also why an unfiltered form is
    unrepresentable rather than merely refused, the DP rejecting any filter but
    those two keys.

    `columns`, when given, is signed as the ticket's projection, in that order;
    omitted, no key is sent and the ticket streams the macro's full shape.

    Raises `httpx.HTTPStatusError` on any non-2xx; `_open_ticket_stream` maps it
    (`cp_retry.classify_cp_error`). The status worth naming here is **409**: the
    mask-completion gate, described on `open_read_masked_stream`.
    """
    body: dict[str, object] = {"prep_sample_idx": prep_sample_idx, "mask_idx": mask_idx}
    if columns is not None:
        body["columns"] = list(columns)
    resp = await http.post(URL_READ_MASKED_DOGET, json=body)
    resp.raise_for_status()
    return base64.b64decode(resp.json()["ticket"])


@asynccontextmanager
async def open_read_masked_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    prep_sample_idx: int,
    mask_idx: int,
    relation: str = "masked_reads",
    columns: Sequence[str] | None = None,
) -> AsyncIterator[str]:
    """Mint a `(prep_sample_idx, mask_idx)`-scoped read_masked DoGet ticket (CO→CP)
    and stream that sample's passing masked reads (CO→DP Flight) into `conn` as
    `relation`, yielding the registered relation name.

    PER-SAMPLE, where `open_read_block_stream` is per-BLOCK. A block ticket resolves
    its reads (raw or masked) from the work ticket, so a block job cannot ask for
    the wrong kind; this one names the sample and the mask config outright, which is
    what a per-sample consumer has and a block identity would not give it.

    The relation carries the data plane's `read_masked` macro columns —
    `mask_idx, prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2,
    qual2` — with the trims already applied and the macro's unconditional
    `reason = 'pass'` excluding human/host reads by construction. `columns` narrows
    that to the named subset, in that order.

    **Completion gate, requiring no code here.** The CP refuses to sign unless
    `mask_sample.state = 'completed'` for this pair, so the mint fails with a 409
    (`ControlPlaneCallFailed`, UNKNOWN_PERMANENT) for a mask still in flight
    ('pending'), a withdrawn run ('invalidated'), or no gate row at all — each of
    which would otherwise yield an absent or silently partial pass-set. A consumer
    does not re-derive that check.

    **Reference the relation exactly ONCE**, the same constraint
    `open_read_block_stream` documents above. Handing the name straight to a miint
    table function works; the exceptions are miint's fixed-temp-name paths, listed
    under "Reading tables/views inside table functions" in docs/duckdb-miint.md. A
    caller needing more than one pass materializes with `CREATE TABLE … AS SELECT`
    inside the body, paying the memory that buys.

    An EMPTY stream is legitimate, not an error: a completed mask can carry 0
    passing reads (a blank/no-template control, or a fully host/QC-filtered sample),
    and a zero-row Arrow stream still carries its schema, so a caller materializes a
    valid empty table and runs to a clean no-op.

    **The body must read every row** (`require_drained`, see
    `qiita_common.flight_stream.CountedStream`): an aligner emits no row for a read
    it never saw, so its output cannot show one went missing, and the count is the
    only place a lost read shows.

    Rides the shared `_open_ticket_stream`, so the CP client is closed as soon as
    the ticket is minted; only the Flight client/stream stays open for the body's
    duration. `data_plane_url` resolves from `get_settings()`.
    """

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_read_masked_doget_ticket(
            http=http, prep_sample_idx=prep_sample_idx, mask_idx=mask_idx, columns=columns
        )

    async with _open_ticket_stream(
        conn, mint=_mint, relation=relation, require_drained=True
    ) as rel:
        yield rel


async def fetch_alignment_doget_ticket(
    *,
    http: httpx.AsyncClient,
    work_ticket_idx: int,
    columns: Sequence[str],
    denovo: bool = False,
) -> bytes:
    """POST /alignment/ticket/doget and return the raw signed ticket bytes.

    The row scope is NOT a parameter: unlike `fetch_reference_doget_ticket`
    (which takes `table` + `feature_idx`), the CP reads the `alignment_idx` and
    the `prep_sample_idx` cohort from the work ticket's `action_context` (set at
    plan time) and signs them itself, keeping the potentially large cohort
    CP-side rather than on the wire. Called at job RUNTIME (short-TTL ticket; a
    SLURM queue can outlive a submit-time ticket), same rationale as the
    reference-chunk mint.

    `columns` IS a parameter, and required, because it is the one part of the
    ticket the control plane cannot derive: only the caller knows which columns
    it will bind. The CP validates them against a per-table allowlist and signs
    them; the DP then streams exactly those, in that order.

    `denovo` names WHICH of the ticket's alignment runs to sign. A combined
    feature table's two arms are two runs on one ticket, so the job mints twice;
    the CP 422s `denovo=True` against a ticket that carries no de novo arm rather
    than falling back to the reference one.

    `http` is the authed httpx client (Bearer with the compute SA PAT, base_url =
    the CP) from `cp_client.make_cp_client()`. The CP returns the ticket
    base64-encoded; this decodes it to the raw bytes `open_doget_stream` wraps in a
    `flight.Ticket`. Raises `httpx.HTTPStatusError` on any non-2xx (404 missing
    ticket, 422 absent/invalid feature-table scope or bad column list, 403
    missing scope, 5xx) — the caller maps it to a BackendFailure.
    """
    resp = await http.post(
        URL_ALIGNMENT_DOGET,
        json={
            "work_ticket_idx": work_ticket_idx,
            "columns": list(columns),
            "denovo": denovo,
        },
    )
    resp.raise_for_status()
    return base64.b64decode(resp.json()["ticket"])


@asynccontextmanager
async def open_alignment_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    work_ticket_idx: int,
    columns: Sequence[str],
    relation: str = "alignment",
    denovo: bool = False,
) -> AsyncIterator[str]:
    """Mint a work-ticket-scoped `alignment` DoGet ticket (CO→CP) and stream that
    alignment run's rows (CO→DP Flight) into `conn` as `relation`, yielding the
    registered relation name for the caller to materialize from inside the
    `async with` body.

    `columns` is the caller's, carried through untouched: it is signed into the
    ticket and the DP streams exactly those columns, in that order, so the
    relation's schema is whatever was asked for. No default is supplied here on
    purpose — a seam-level default would quietly become a second source of truth
    for a list only the consumer can be right about.

    The caller MATERIALIZES the stream to a real non-temp TABLE (`woltka_ogu`
    resolves its source on a separate connection → a registered view is invisible
    there; see docs/duckdb-miint.md), which also drains the stream so the Flight
    client can close before the compute.

    `denovo` picks which of the ticket's two alignment runs to stream — a combined
    feature table estimates over both, and one mint returns one. The cohort is the
    ticket's either way.

    Rides the shared `_open_ticket_stream`, so (like `open_reference_chunk_stream`)
    the CP client is closed as soon as the ticket is minted; only the Flight
    client/stream stays open for the body's duration. `data_plane_url` resolves from
    `get_settings()`.
    """

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_alignment_doget_ticket(
            http=http, work_ticket_idx=work_ticket_idx, columns=columns, denovo=denovo
        )

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel


@asynccontextmanager
async def open_assembled_sequence_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    prep_sample_idx: int,
    processing_idx: int,
    relation: str = "assembled_lengths",
) -> AsyncIterator[str]:
    """Mint a run-scoped DoGet ticket (CO→CP) and stream that assembly run's
    `assembled_sequence` rows — `(feature_idx, sequence_hash, sequence_length_bp)`,
    one per contig — into `conn` as `relation`.

    The de novo arm's lengths source, and the assembly twin of
    `open_reference_sequences_stream`. Two differences follow from the ticket being
    run-scoped where that one is reference-scoped: a cohort needs N of these rather
    than one, and each is single-consumption, so the caller appends them all into
    one relation before anything reads them twice.

    Whole-run, like its reference twin and for the same reason — the coverage
    denominator is the genome's full length, including contigs nothing aligned to.
    The data plane refuses a `feature_idx` filter on this table outright, so there
    is no narrowed form to reach for by mistake.
    """

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_assembly_doget_ticket(
            http=http,
            prep_sample_idx=prep_sample_idx,
            processing_idx=processing_idx,
            table=ASSEMBLED_SEQUENCE_TABLE,
        )

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel


@asynccontextmanager
async def open_reference_sequences_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    relation: str = "reference_lengths",
) -> AsyncIterator[str]:
    """Mint a WHOLE-reference `reference_sequences` DoGet ticket (CO→CP) and stream
    its per-feature lengths (`qiita_common.analytic.LENGTH_COLUMNS`) into `conn` as `relation`,
    yielding the registered relation name.

    The feature-table job reads `(feature_idx, sequence_length_bp)` from it to
    build per-genome length denominators for `genome_coverage`. Whole-reference
    (`feature_idx=None`) on purpose: the coverage denominator is the FULL genome
    length, so every contig's length is needed — including contigs with no
    alignment in the cohort.
    """
    async with _open_whole_reference_stream(
        conn,
        reference_idx=reference_idx,
        table=REFERENCE_SEQUENCES_TABLE,
        relation=relation,
        columns=LENGTH_COLUMNS,
    ) as rel:
        yield rel


async def fetch_assembly_doget_ticket(
    *,
    http: httpx.AsyncClient,
    prep_sample_idx: int,
    processing_idx: int,
    table: str,
) -> bytes:
    """POST /assembly/ticket/doget and return the raw signed ticket bytes.

    The body names the assembly RUN — a `(prep_sample_idx, processing_idx)` pair
    — and that pair is what the CP signs; the data plane resolves the run's
    contigs itself (see `routes/assembly.py`).

    `http` is the authed httpx client (Bearer with the compute SA PAT, base_url =
    the CP) from `cp_client.make_cp_client()`. The CP returns the ticket
    base64-encoded; this decodes it to the raw bytes `open_doget_stream` wraps in
    a `flight.Ticket`. Raises `httpx.HTTPStatusError` on any non-2xx (404 a pair
    that never assembled, 422 an unknown table, 403 missing scope, 5xx) — the
    caller maps it to a BackendFailure.
    """
    resp = await http.post(
        URL_ASSEMBLY_DOGET,
        json={
            "prep_sample_idx": prep_sample_idx,
            "processing_idx": processing_idx,
            "table": table,
        },
    )
    resp.raise_for_status()
    return base64.b64decode(resp.json()["ticket"])


@asynccontextmanager
async def open_assembly_chunk_stream(
    conn: duckdb.DuckDBPyConnection,
    *,
    prep_sample_idx: int,
    processing_idx: int,
    relation: str = "assembly_chunks",
) -> AsyncIterator[str]:
    """Mint a run-scoped DoGet ticket (CO→CP) and stream that assembly run's
    `assembled_sequence_chunks` rows (CO→DP Flight) into `conn` as `relation`,
    yielding the registered relation name for the caller to reassemble from
    inside the `async with` body.

    The assembly twin of `open_reference_chunk_stream`, and reassembled the same
    way: `SELECT feature_idx, string_agg(chunk_data, '' ORDER BY chunk_index)
    FROM <relation> GROUP BY feature_idx`. Which contigs arrive follows from the
    signed pair, not from the caller — a job asks for "this run's contigs" and
    cannot name features of its own.

    Rides the shared `_open_ticket_stream`, so the CP client is closed as soon as
    the ticket is minted; only the Flight client/stream stays open for the body's
    duration. `data_plane_url` resolves from `get_settings()`.
    """

    async def _mint(http: httpx.AsyncClient) -> bytes:
        return await fetch_assembly_doget_ticket(
            http=http,
            prep_sample_idx=prep_sample_idx,
            processing_idx=processing_idx,
            table=ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
        )

    async with _open_ticket_stream(conn, mint=_mint, relation=relation) as rel:
        yield rel
