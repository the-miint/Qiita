"""qiita user CLI — reference list / load / export subcommands.

`reference list` lists references with their built index types. `reference
load` submits a reference-add workflow (uploading its inputs, or naming them by
path under `--local`) and, unless `--no-watch`, waits for its ticket to finish.
`reference export` writes one FASTA.gz or Parquet file per genome, streaming
its sequence chunks from the data plane.
"""

import argparse
import asyncio
import base64
import contextlib
import json
import os
import sys
from pathlib import Path
from typing import Any

from qiita_common.api_paths import (
    PATH_REFERENCE_DOGET,
    PATH_REFERENCE_GENOME_MEMBER,
    PATH_REFERENCE_INDEX,
    PATH_REFERENCE_PREFIX,
)
from qiita_common.chunking import reassemble_chunks_expr
from qiita_common.flight_stream import StreamRowCountMismatch, open_counted_stream
from qiita_common.models import (
    ReferenceStatus,
    WorkTicketState,
)
from qiita_common.sql import sql_string_literal

from .. import _common, _reference_handle

# The reference_sequence_chunks columns the DoGet stream carries. The FASTA
# writer reassembles chunk_data ordered by chunk_index per feature_idx.
_CHUNKS_TABLE = "reference_sequence_chunks"


def _handle_reference_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """List references with their built index types, filtered by --host /
    --active / --index-type — discover the name and version for
    --host-rype-reference etc.

    Index types come from a separate endpoint (GET /reference/{idx}/index), so
    each listed reference costs one extra GET — fine for a human discovery
    command. With --index-type, references lacking that built index are dropped,
    so the result is exactly the set submit-host-filter-pool's readiness gate
    (`_assert_host_reference_ready`) accepts.

    That `/index` endpoint requires the `reference:read` scope (it exposes
    `fs_path`), so — unlike `prep-protocol list` — this command needs a token
    carrying that scope; a token without it fails on the first per-row call."""
    params: dict[str, str] = {}
    if args.host:
        params["is_host"] = "true"
    if args.active:
        params["status"] = ReferenceStatus.ACTIVE.value

    def _fetch(token: str) -> list:
        references = _common.call(
            "GET", args.base_url, token, PATH_REFERENCE_PREFIX, params=params or None
        )
        enriched: list = []
        for reference in references:
            idx = reference["reference_idx"]
            indexes = _common.call(
                "GET",
                args.base_url,
                token,
                f"{PATH_REFERENCE_PREFIX}{PATH_REFERENCE_INDEX.format(reference_idx=idx)}",
            )
            index_types = sorted({row["index_type"] for row in indexes})
            if args.index_type and args.index_type not in index_types:
                continue
            enriched.append({**reference, "index_types": index_types})
        return enriched

    return _common.run_http_subcommand(_fetch)


async def _run_reference_load(
    *,
    base_url: str,
    token: str,
    data_plane_url: str | None,
    args: argparse.Namespace,
) -> dict:
    """Construct real httpx + (for remote ingest) pyarrow.flight clients and
    drive `do_reference_load`. Lives next to the CLI handler so the handler
    stays a thin argparse → entry-point shim; the entry point itself
    (in cli.reference_load) takes injected clients so tests bypass this
    function entirely.

    Under `--local` no bytes cross the wire, so no Flight client is built and
    `--data-plane-url` is not needed; the by-path manifest + companions ride in
    action_context. The remote path requires `--data-plane-url`."""
    import httpx as _httpx

    from ..reference_load import do_reference_load

    # A resumed load binds to the reference holding --name/--version; a new one
    # creates it. `do_reference_load` takes exactly one of the two forms.
    reference_idx: int | None = None
    name: str | None = args.name
    version: str | None = args.version
    if args.resume:
        reference_idx = _reference_handle.lookup_reference_idx(
            base_url, token, args.name, args.version
        )
        if reference_idx is None:
            raise ValueError(
                f"--resume: no reference is named {args.name!r} version {args.version!r};"
                " drop --resume to create it"
            )
        name = version = None

    # Shared keyword args for both ingest modes.
    common_kwargs: dict[str, Any] = dict(
        token=token,
        local=args.local,
        fasta_path=args.fasta,
        fasta_manifest_path=args.fasta_manifest,
        name=name,
        version=version,
        kind=args.kind,
        host=args.host,
        shard_index=args.shard_index,
        reference_idx=reference_idx,
        taxonomy_path=args.taxonomy,
        tree_path=args.tree,
        jplace_path=args.jplace,
        genome_map_path=args.genome_map,
        allow_genome_conflicts=args.allow_genome_conflicts,
        gff_path=args.gff,
        build_rype=not args.no_rype_index,
        build_minimap2=not args.no_minimap2_index,
        build_bowtie2=not args.no_bowtie2_index,
        rype_w=args.rype_w,
        minimap2_preset=args.minimap2_preset,
        watch=not args.no_watch,
        poll_interval_seconds=args.poll_interval,
        timeout_seconds=args.timeout,
        mem_gb=args.mem_gb,
    )

    if args.local:
        async with _httpx.AsyncClient(
            base_url=base_url, timeout=_common.CLI_HTTP_TIMEOUT_SECONDS
        ) as http:
            return await do_reference_load(http=http, flight_client=None, **common_kwargs)

    if not data_plane_url:
        raise ValueError("--data-plane-url is required for remote ingest (or use --local)")

    import pyarrow.flight as flight

    flight_client = flight.FlightClient(data_plane_url)
    try:
        async with _httpx.AsyncClient(
            base_url=base_url, timeout=_common.CLI_HTTP_TIMEOUT_SECONDS
        ) as http:
            return await do_reference_load(http=http, flight_client=flight_client, **common_kwargs)
    finally:
        flight_client.close()


def _handle_reference_load(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Entry point for `qiita reference load`. Reads the PAT, builds
    a real httpx + flight client, and calls `do_reference_load`. Maps
    every known failure shape to exit 1 with a stderr message —
    no silent retry, no buried traceback. Terminal work_ticket=failed
    also exits 1 so callers wrapping this in a Makefile / CI step get
    the build break."""
    import httpx as _httpx
    import pyarrow.flight as _flight

    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    try:
        result = asyncio.run(
            _run_reference_load(
                base_url=args.base_url,
                token=token,
                data_plane_url=args.data_plane_url,
                args=args,
            )
        )
        public = _common.rewrite_output(_serializable(result), token)
    except _httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except _httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1
    except _flight.FlightError as exc:
        # Catch the gRPC-level error explicitly so the operator sees a
        # formatted error line instead of a raw traceback. FlightError is
        # NOT a RuntimeError subclass, so the catch-all below would miss
        # it. Common shapes: network refused, expired ticket, DP
        # rejected the stream mid-write.
        print(f"flight error: {exc}", file=sys.stderr)
        return 1
    except (RuntimeError, ValueError, TimeoutError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    # Under --watch, anything but a COMPLETED ticket surfaces as exit 1, not exit
    # 0 — a CI step wrapping this CLI must distinguish a successful reference
    # build from one that didn't produce a reference. The JSON body still goes to
    # stdout so the caller can see the failure_reason.
    #
    # Tested against COMPLETED rather than against a list of bad states: `no_data`
    # is a terminal outcome that builds nothing, and a positive list of failures
    # would let it — and every future state — exit 0 as a success.
    #
    # `state` is absent under --no-watch (we returned before the ticket reached an
    # outcome), and that is not a failure: the caller polls it themselves.
    work_ticket = result.get("work_ticket") or {}
    final_state = work_ticket.get("state")
    print(json.dumps(public, indent=2))
    if final_state is not None and final_state != WorkTicketState.COMPLETED.value:
        return 1
    return 0


def _serializable(obj):
    """Recursively replace Pydantic / Path values with their JSON form so
    `json.dumps` succeeds on the result dict (which carries upload-idx
    metadata + the final work_ticket body)."""
    from pathlib import Path as _Path

    if isinstance(obj, dict):
        return {k: _serializable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_serializable(v) for v in obj]
    if isinstance(obj, _Path):
        return str(obj)
    return obj


# ---------------------------------------------------------------------------
# `qiita reference export` — pull a genome's sequences to FASTA.gz or Parquet
# ---------------------------------------------------------------------------

_EXPORT_FORMATS = ("fasta", "parquet")


def _resolve_genome_members(base_url: str, token: str, *, reference_idx: int, genome_idx: int):
    """GET a genome's member features (feature_idx + the reference's accession)
    within one reference, via the genome-member resolver route. Returns the list
    of `{feature_idx, accession}` (404 → HTTPStatusError, surfaced by the caller)."""
    path = (
        f"{PATH_REFERENCE_PREFIX}"
        f"{PATH_REFERENCE_GENOME_MEMBER.format(reference_idx=reference_idx, genome_idx=genome_idx)}"
    )
    return _common.call("GET", base_url, token, path)


def _create_chunks_doget_ticket(
    base_url: str, token: str, *, reference_idx: int, feature_idxs: list[int]
) -> bytes:
    """POST a DoGet ticket scoped to this reference + feature set for the
    reference_sequence_chunks table, returning the decoded signed ticket bytes."""
    path = f"{PATH_REFERENCE_PREFIX}{PATH_REFERENCE_DOGET.format(reference_idx=reference_idx)}"
    resp = _common.call(
        "POST",
        base_url,
        token,
        path,
        json={"table": _CHUNKS_TABLE, "feature_idx": feature_idxs},
    )
    return base64.b64decode(resp["ticket"])


def _atomic_write(target: Path, write_fn, verify=None):
    """Run `write_fn(partial)` then atomically rename the partial into place; on
    any failure remove the partial so a retry never finds a half-written file. No
    restrictive chmod — reference sequences are public reference data, unlike the
    privacy-masked read export. Returns whatever `write_fn(partial)` returns.

    `verify`, when given, runs between the write and the rename: a stream whose row
    count check fails leaves no file under `target`."""
    partial = target.parent / f"{target.name}.partial"
    try:
        result = write_fn(partial)
        if verify is not None:
            verify()
        os.replace(partial, target)
        return result
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            partial.unlink()
        raise


def _write_genome_parquet(reader, target: Path, verify=None) -> int:
    """Stream the DoGet chunk reader straight to a zstd Parquet (the raw
    `reference_sequence_chunks` rows: feature_idx, chunk_index, chunk_data). No
    DuckDB hop, so the bulk sequence bytes are never materialized into DuckDB
    vectors. Row groups are sized by `RowGroupBuffer`. Returns the number of DISTINCT
    feature_idx written (reduced per batch, so the set stays feature-scale, not
    chunk-scale) so the caller can detect a short export — fewer features than
    were requested, e.g. an indexing reference whose chunks are not in DuckLake
    yet."""
    import pyarrow.compute as pc  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415
    from qiita_common.parquet import PARQUET_COMPRESSION, RowGroupBuffer  # noqa: PLC0415

    def _write(partial: Path) -> int:
        writer = pq.ParquetWriter(partial, reader.schema, compression=PARQUET_COMPRESSION)
        seen: set[int] = set()
        try:
            buffer = RowGroupBuffer(writer)
            for batch in reader:
                seen.update(pc.unique(batch.column("feature_idx")).to_pylist())
                buffer.add(batch)
            buffer.flush()
        finally:
            writer.close()
        return len(seen)

    return _atomic_write(target, _write, verify)


def _write_genome_fasta(
    reader, accession_map: dict[int, str | None], target: Path, con, verify=None
) -> int:
    """Reassemble each feature's sequence from the DoGet chunk stream and write a
    gzipped FASTA via miint's FORMAT FASTA writer, using the reference's accession
    as each record header. `con` is a shared miint DuckDB connection. Returns the
    number of FASTA records (one per distinct feature_idx) written, so the caller
    can detect a short export.

    The header (accession) is carried as DATA (a registered column), never inlined
    into the COPY SQL — so it presents no SQL-injection surface; only the output
    path is inlined, as a quoted SQL literal. A feature with a NULL accession (a
    non-FASTA ingest, or a pre-accession-column row) falls back to a
    `feature_<idx>` header so the FASTA stays valid and traceable.

    Strand caveat: chunk bytes are stored as the ORIGINAL submitted strand, never
    normalized — but the feature_idx dedup is by CANONICAL hash (a sequence and
    its reverse complement collapse to one feature_idx), and only the
    representative record's chunks survive. So a reverse-complement-equal input
    exports the representative record's original strand, which may be the other
    orientation than the one a given accession was submitted with.

    Case is the half of that which IS normalized: chunks are stored upper case
    (`normalized_sequence_expr`), so an export does not reproduce the soft-masking
    of a submitted FASTA. Rows written before that normalization landed keep their
    submitted casing until the reference is loaded again."""
    import pyarrow as pa  # noqa: PLC0415

    con.register("chunks", reader)
    acc_tbl = pa.table(
        {
            "feature_idx": pa.array(list(accession_map.keys()), pa.int64()),
            "accession": pa.array(list(accession_map.values()), pa.string()),
        }
    )
    con.register("accession_map", acc_tbl)
    try:

        def _write(partial: Path) -> int:
            # COPY ... TO returns a single-row `Count` = records written.
            (count,) = con.execute(
                "COPY (SELECT coalesce(m.accession, 'feature_' || c.feature_idx) AS read_id,"
                f"        {reassemble_chunks_expr('c.')} AS sequence1"
                "   FROM chunks c JOIN accession_map m USING (feature_idx)"
                "  GROUP BY c.feature_idx, m.accession"
                "  ORDER BY c.feature_idx)"
                f" TO {sql_string_literal(partial)} (FORMAT FASTA, COMPRESSION 'gzip')"
            ).fetchone()
            return count

        return _atomic_write(target, _write, verify)
    finally:
        con.unregister("chunks")
        con.unregister("accession_map")


class _IncompleteExportError(Exception):
    """A genome's export wrote fewer sequences than the reference reports as its
    members — the sequence bytes are not (yet) fully registered in DuckLake (an
    indexing reference, or one with a partial delete). Raised rather than handing
    back a file that looks complete but silently drops contigs (the member route
    already 404s an empty genome; this is the same fail-loud contract for the
    export writers)."""


def _export_one_genome(
    *,
    base_url: str,
    token: str,
    flight_client,
    con,
    reference_idx: int,
    file_stem: str,
    genome_idx: int,
    fmt: str,
    output_dir: Path,
) -> Path:
    """Resolve one genome's members, DoGet its sequence chunks, and write the
    requested format to `<file_stem>.<genome_idx>.{fasta.gz|parquet}` under
    output_dir (`_export_file_stem`). Returns the written path. A feature shared across genomes (a
    plasmid) is included for each of its genomes — the many-to-many payoff.

    Fails loud on a SHORT export: if the writer emits fewer distinct features than
    the genome has members (the reference's sequence bytes are not fully in
    DuckLake), the just-written file is removed and `_IncompleteExportError` is
    raised, so a not-fully-registered reference never yields a silently truncated
    export that looks complete."""
    import pyarrow.flight as flight  # noqa: PLC0415

    members = _resolve_genome_members(
        base_url, token, reference_idx=reference_idx, genome_idx=genome_idx
    )
    feature_idxs = [m["feature_idx"] for m in members]
    ticket = _create_chunks_doget_ticket(
        base_url, token, reference_idx=reference_idx, feature_idxs=feature_idxs
    )
    if fmt == "parquet":
        # Parquet streams straight to a ParquetWriter (no Acero), keeping the bulk
        # chunk buffers zero-copy — so no buffer realignment is needed.
        target = output_dir / f"{file_stem}.{genome_idx}.parquet"
        with open_counted_stream(flight_client, ticket, name=target.name) as stream:
            written = _write_genome_parquet(stream.reader, target, verify=stream.verify)
    else:
        # The FASTA path registers the reader into DuckDB (miint FORMAT FASTA via
        # Acero), so ask the Flight reader to realign each buffer on receive —
        # otherwise Acero logs a "poorly aligned input buffer" warning per column
        # per batch (apache/arrow#37195), matching the masked-read export's fastq path.
        import pyarrow.ipc as ipc  # noqa: PLC0415

        read_opts = flight.FlightCallOptions(
            read_options=ipc.IpcReadOptions(ensure_alignment=ipc.Alignment.DataTypeSpecific)
        )
        target = output_dir / f"{file_stem}.{genome_idx}.fasta.gz"
        accession_map = {m["feature_idx"]: m["accession"] for m in members}
        with open_counted_stream(
            flight_client, ticket, name=target.name, options=read_opts
        ) as stream:
            written = _write_genome_fasta(
                stream.reader, accession_map, target, con, verify=stream.verify
            )
    expected = len(feature_idxs)
    if written < expected:
        with contextlib.suppress(FileNotFoundError):
            target.unlink()
        raise _IncompleteExportError(
            f"genome {genome_idx}: wrote {written} of {expected} member sequence(s) — the "
            "reference's sequence bytes are not fully registered in DuckLake (e.g. an "
            "indexing reference, or one with a partial delete); refusing to leave an "
            "incomplete export on disk."
        )
    return target


def _export_file_stem(name: str, version: str) -> str:
    """`<name>_<version>`, the start of each exported file's name, with each `%` and
    `_` in the name written `%25` and `%5F`: the first `_` of the stem then ends the
    name, so two references never share a stem (`a_b 1` and `a b_1` would both give
    `a_b_1`). A case-insensitive filesystem still holds `WoL 3` and `wol 3`'s files
    as one. Refuses a name or version that would put the file outside the output
    directory."""
    escaped_name = name.replace("%", "%25").replace("_", "%5F")
    stem = f"{escaped_name}_{version}"
    if "/" in stem or "\0" in stem or stem.startswith("."):
        raise ValueError(
            f"reference {name!r} version {version!r} cannot name an export file:"
            " it contains '/' or NUL, or starts with '.'"
        )
    return stem


def _handle_reference_genome_export(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Entry point for `qiita reference export`. For each `--genome-idx`, resolves
    the genome's members, DoGets its sequence chunks from the data plane, and
    writes one file per genome (FASTA.gz or Parquet). Requires `reference:read`
    (the member route requires it and the reference DoGet ticket route accepts it —
    reference sequences are public reference data). Fails loudly (exit 1) on the
    first HTTP / Flight error or a short export (fewer sequences than the genome's
    members — a not-fully-registered reference; the incomplete file is removed),
    never a silent skip; genomes written before the failure remain on disk (each
    file is written atomically, so every one present is complete)."""
    import pyarrow.flight as flight  # noqa: PLC0415

    from ...miint import connect_with_miint

    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    try:
        file_stem = _export_file_stem(*args.reference)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    output_dir: Path = args.output_dir
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(f"error: could not create output directory {output_dir}: {exc}", file=sys.stderr)
        return 2

    # The FASTA writer needs a miint DuckDB connection; open it once and reuse it
    # across every genome. Parquet streams straight to a ParquetWriter (no miint).
    # Both are built INSIDE the try so a failure constructing one (e.g. a malformed
    # --data-plane-url) still runs the finally and closes the other.
    con = None
    flight_client = None
    written: list[Path] = []
    try:
        con = connect_with_miint() if args.format == "fasta" else None
        flight_client = flight.FlightClient(args.data_plane_url)
        for genome_idx in args.genome_idx:
            written.append(
                _export_one_genome(
                    base_url=args.base_url,
                    token=token,
                    flight_client=flight_client,
                    con=con,
                    reference_idx=args.reference_idx,
                    file_stem=file_stem,
                    genome_idx=genome_idx,
                    fmt=args.format,
                    output_dir=output_dir,
                )
            )
    except _common.httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except _common.httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1
    except flight.FlightError as exc:
        print(f"flight error: {exc}", file=sys.stderr)
        return 1
    except (_IncompleteExportError, StreamRowCountMismatch) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        if flight_client is not None:
            flight_client.close()
        if con is not None:
            con.close()

    print(f"exported {len(written)} genome(s) to {output_dir}: {[str(p) for p in written]}")
    return 0
