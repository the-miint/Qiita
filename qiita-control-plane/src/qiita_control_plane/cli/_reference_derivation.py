"""Reference-derivation CLI under `qiita reference`.

`derive-host` derives a host reference from an active one minus the contigs flagged
not-host on it, and builds its host-filter indexes: POST /reference/{source}/derive
creates the reference and snapshots the flags (`reference:write`), then POST
/work-ticket runs host-reference-derive on it.

`derive-genome-subset` derives a reference holding only the named genomes of an active
one (not a host reference): POST /reference/{source}/derive-genome-subset creates the
reference and snapshots the genomes (`reference:write`), then POST /work-ticket runs
reference-genome-subset-derive on it.

`derivation` reads GET /reference/{idx}/derivation (`reference:read`): the
reference a derived reference came from and what its snapshot holds.

`.reference_load` is imported inside functions: `cli.user` imports this module
eagerly, and `.reference_load` must stay out of that closure (see `_build_parser`).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from typing import Any

from qiita_common.api_paths import (
    PATH_REFERENCE_DERIVATION,
    PATH_REFERENCE_PREFIX,
    URL_REFERENCE_DERIVE,
    URL_REFERENCE_DERIVE_GENOME_SUBSET,
    URL_REFERENCE_INDEX,
    URL_WORK_TICKET_PREFIX,
)
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    MINIMAP2_HOST_PRESETS,
    GenomeSource,
    ScopeTargetKind,
)

from . import _common
from ._reference_handle import add_reference_argument

_log = logging.getLogger(__name__)

HOST_REFERENCE_DERIVE_ACTION_ID = "host-reference-derive"
HOST_REFERENCE_DERIVE_ACTION_VERSION = "1.1.0"
GENOME_SUBSET_DERIVE_ACTION_ID = "reference-genome-subset-derive"
GENOME_SUBSET_DERIVE_ACTION_VERSION = "1.0.0"

# The host-filter index types the workflow can build, each with its builder's
# selection key in the action context and the build param `derive-host` carries
# over from the source's index: (build key, param key, the source index's param,
# the option that overrides it).
_HOST_INDEXES = {
    HOST_FILTER_INDEX_TYPE_RYPE: ("build_rype", "rype_w", "w", "--rype-w"),
    HOST_FILTER_INDEX_TYPE_MINIMAP2: (
        "build_minimap2",
        "minimap2_preset",
        "preset",
        "--minimap2-preset",
    ),
}


def _source_host_indexes(rows: list[dict]) -> dict[str, dict]:
    """Each host index type's newest whole-reference row (the list is newest first),
    the row host filtering resolves (`_resolve_reference_index_path`). A shard row
    belongs to a sharded analysis index, not a host one."""
    newest: dict[str, dict] = {}
    for row in rows:
        if row["index_type"] in _HOST_INDEXES and row["shard_id"] is None:
            newest.setdefault(row["index_type"], row)
    return newest


def _derive_context(
    source_reference_idx: int,
    source_indexes: dict[str, dict],
    *,
    allowed: dict[str, bool],
    overrides: dict[str, Any],
) -> dict[str, Any]:
    """host-reference-derive's action context: rebuild each index type the source
    has and the caller did not opt out of, with the source's build param unless the
    caller overrides it. Raises before anything is created."""
    if not source_indexes:
        raise ValueError("the source reference has no host index (rype or minimap2) to rebuild")
    context: dict[str, Any] = {"source_reference_idx": source_reference_idx}
    for index_type, (build_key, param_key, source_param, flag) in _HOST_INDEXES.items():
        build = allowed[build_key] and index_type in source_indexes
        context[build_key] = build
        override = overrides[param_key]
        if not build:
            if override is not None:
                raise ValueError(f"{flag} was given but no {index_type} index will be built")
            continue
        if override is not None:
            context[param_key] = override
            continue
        source_index = source_indexes[index_type]
        if source_param not in source_index["params"]:
            # Rebuilding with the builder's default could quietly differ from the source.
            raise ValueError(
                f"the source reference's {index_type} index"
                f" {source_index['reference_index_idx']} records no {source_param!r};"
                f" give {flag}"
            )
        context[param_key] = source_index["params"][source_param]
    if not any(context[build_key] for build_key, *_ in _HOST_INDEXES.values()):
        raise ValueError(
            f"the source reference has {sorted(source_indexes)}; with the"
            " --no-*-index flags given, the derive would build no index"
        )
    return context


async def _submit_and_watch(
    http,
    token: str,
    *,
    reference_idx: int,
    action_id: str,
    action_version: str,
    action_context: dict[str, Any],
    mem_gb: int | None,
    watch: bool,
    poll_interval_seconds: float | None,
    timeout_seconds: float | None,
) -> dict[str, Any]:
    """Submit the workflow that fills in derived reference `reference_idx`, and (when
    `watch`) poll its ticket. Returns `reference_idx`, `work_ticket_idx`,
    `action_context` and, when watched, the final `work_ticket` body. A failed submit
    is logged with the body to POST by hand, since the derived reference stays
    `pending` without it."""
    from ._watch import DEFAULT_POLL_INTERVAL_SECONDS, DEFAULT_POLL_TIMEOUT_SECONDS
    from .reference_load import _post, watch_work_ticket

    submit_body: dict[str, Any] = {
        "action_id": action_id,
        "action_version": action_version,
        "scope_target": {"kind": ScopeTargetKind.REFERENCE, "reference_idx": reference_idx},
        "action_context": action_context,
    }
    if mem_gb is not None:
        submit_body["resource_override"] = {"mem_gb": mem_gb}
    try:
        submit = await _post(
            http, token, URL_WORK_TICKET_PREFIX, body=submit_body, expected_status=(202,)
        )
    except Exception:
        _log.error(
            "reference %d was derived but %s was not submitted on it;"
            " it stays pending until it is deleted or this body is POSTed to %s: %s",
            reference_idx,
            action_id,
            URL_WORK_TICKET_PREFIX,
            json.dumps(submit_body),
        )
        raise
    work_ticket_idx = submit["work_ticket_idx"]
    _log.info("submitted work_ticket %d for reference %d", work_ticket_idx, reference_idx)

    result: dict[str, Any] = {
        "reference_idx": reference_idx,
        "work_ticket_idx": work_ticket_idx,
        "action_context": action_context,
    }
    if watch:
        result["work_ticket"] = await watch_work_ticket(
            http,
            token,
            work_ticket_idx,
            poll_interval_seconds=(
                DEFAULT_POLL_INTERVAL_SECONDS
                if poll_interval_seconds is None
                else poll_interval_seconds
            ),
            timeout_seconds=(
                DEFAULT_POLL_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
            ),
        )
    return result


def read_genome_list(path: str) -> list[str]:
    """The genome ids in `path`, one per non-blank line. Refuses a line holding more
    than one field, and a file that names none."""
    with open(path, encoding="utf-8") as fh:
        ids = [line.strip() for line in fh if line.strip()]
    if bad := next((i for i in ids if len(i.split()) > 1), None):
        raise ValueError(f"{path}: a line holds more than one genome id: {bad!r}")
    if not ids:
        raise ValueError(f"{path} names no genome")
    return ids


async def do_genome_subset_derive(
    *,
    http,
    token: str,
    source_reference_idx: int,
    name: str,
    version: str,
    genome_source: str,
    genome_source_ids: list[str],
    mem_gb: int | None = None,
    watch: bool = True,
    poll_interval_seconds: float | None = None,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Derive a reference holding only the named genomes of `source_reference_idx` and
    submit reference-genome-subset-derive on it; returns what `_submit_and_watch` does."""
    from .reference_load import _post

    derivation = await _post(
        http,
        token,
        URL_REFERENCE_DERIVE_GENOME_SUBSET.format(reference_idx=source_reference_idx),
        body={
            "name": name,
            "version": version,
            "genome_source": genome_source,
            "genome_source_ids": genome_source_ids,
        },
        expected_status=(201,),
    )
    reference_idx = derivation["reference_idx"]
    _log.info(
        "derived reference %d (%s, %s) from %d, keeping %d genome(s)",
        reference_idx,
        name,
        version,
        source_reference_idx,
        derivation["kept_genome_count"],
    )
    return await _submit_and_watch(
        http,
        token,
        reference_idx=reference_idx,
        action_id=GENOME_SUBSET_DERIVE_ACTION_ID,
        action_version=GENOME_SUBSET_DERIVE_ACTION_VERSION,
        action_context={"source_reference_idx": source_reference_idx},
        mem_gb=mem_gb,
        watch=watch,
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
    )


async def do_host_reference_derive(
    *,
    http,
    token: str,
    source_reference_idx: int,
    name: str,
    version: str,
    build_rype: bool = True,
    build_minimap2: bool = True,
    rype_w: int | None = None,
    minimap2_preset: str | None = None,
    mem_gb: int | None = None,
    watch: bool = True,
    poll_interval_seconds: float | None = None,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Derive a host reference from `source_reference_idx` and submit
    host-reference-derive on it. Returns `reference_idx`, `work_ticket_idx`,
    `action_context` and (when `watch`) the final `work_ticket` body.

    The index selection is settled before anything is created, so a source with no
    host index, or flags that would build none, leaves nothing behind."""
    from .reference_load import _get, _post

    rows = await _get(http, token, URL_REFERENCE_INDEX.format(reference_idx=source_reference_idx))
    action_context = _derive_context(
        source_reference_idx,
        _source_host_indexes(rows),
        allowed={"build_rype": build_rype, "build_minimap2": build_minimap2},
        overrides={"rype_w": rype_w, "minimap2_preset": minimap2_preset},
    )

    derivation = await _post(
        http,
        token,
        URL_REFERENCE_DERIVE.format(reference_idx=source_reference_idx),
        body={"name": name, "version": version},
        expected_status=(201,),
    )
    reference_idx = derivation["reference_idx"]
    _log.info(
        "derived reference %d (%s, %s) from %d, excluding %d contig(s)",
        reference_idx,
        name,
        version,
        source_reference_idx,
        len(derivation["excluded"]),
    )

    return await _submit_and_watch(
        http,
        token,
        reference_idx=reference_idx,
        action_id=HOST_REFERENCE_DERIVE_ACTION_ID,
        action_version=HOST_REFERENCE_DERIVE_ACTION_VERSION,
        action_context=action_context,
        mem_gb=mem_gb,
        watch=watch,
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
    )


def _run_derive(args: argparse.Namespace, derive) -> int:
    """Run `derive(http, token)` and print its result. Exit 1 on any refusal or on a
    watched ticket that does not complete, as `qiita reference load` does."""
    import httpx
    from qiita_common.models import WorkTicketState

    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    async def _run() -> dict:
        async with httpx.AsyncClient(
            base_url=args.base_url, timeout=_common.CLI_HTTP_TIMEOUT_SECONDS
        ) as http:
            return await derive(http, token)

    try:
        result = asyncio.run(_run())
        public = _common.rewrite_output(result, token)
    except httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1
    except (RuntimeError, ValueError, TimeoutError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(public, indent=2))
    state = (result.get("work_ticket") or {}).get("state")
    return 1 if state is not None and state != WorkTicketState.COMPLETED.value else 0


def _handle_derive_host(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _run_derive(
        args,
        lambda http, token: do_host_reference_derive(
            http=http,
            token=token,
            source_reference_idx=args.source_reference_idx,
            name=args.name,
            version=args.version,
            build_rype=not args.no_rype_index,
            build_minimap2=not args.no_minimap2_index,
            rype_w=args.rype_w,
            minimap2_preset=args.minimap2_preset,
            mem_gb=args.mem_gb,
            watch=not args.no_watch,
            poll_interval_seconds=args.poll_interval,
            timeout_seconds=args.timeout,
        ),
    )


def _handle_derive_genome_subset(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    try:
        ids = read_genome_list(args.genome_list)
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return _run_derive(
        args,
        lambda http, token: do_genome_subset_derive(
            http=http,
            token=token,
            source_reference_idx=args.source_reference_idx,
            name=args.name,
            version=args.version,
            genome_source=args.genome_source,
            genome_source_ids=ids,
            mem_gb=args.mem_gb,
            watch=not args.no_watch,
            poll_interval_seconds=args.poll_interval,
            timeout_seconds=args.timeout,
        ),
    )


def _derivation_via_route(base_url: str, token: str, reference_idx: int) -> dict:
    path = f"{PATH_REFERENCE_PREFIX}{PATH_REFERENCE_DERIVATION.format(reference_idx=reference_idx)}"
    return _common.call("GET", base_url, token, path)


def _label(handle: dict | None) -> str:
    """`name version` of a `{name, version}` handle `public_body` wrote, or
    `(deleted reference)`."""
    if handle is None:
        return "(deleted reference)"
    return f"{handle['name']} {handle['version']}"


def _handle_derivation(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    def _render(body: dict | list) -> None:
        print(json.dumps(body, indent=2))
        if isinstance(body, dict):
            kept = body.get("kept_genome_count")
            held = (
                f"keeping {kept} genome(s)"
                if kept is not None
                else f"excluding {len(body.get('excluded', []))} contig(s)"
            )
            print(
                f"reference {_label(body.get('reference'))} derived from"
                f" {_label(body.get('source_reference'))}, {held}.",
                file=sys.stderr,
            )

    return _common.run_http_subcommand(
        lambda t: _derivation_via_route(args.base_url, t, args.reference_idx), render=_render
    )


def add_user_reference_derivation_subparsers(reference_sub) -> None:
    """Register `derive-host`, `derive-genome-subset` and `derivation` under
    `qiita reference`."""
    from ._watch import DEFAULT_POLL_INTERVAL_SECONDS, DEFAULT_POLL_TIMEOUT_SECONDS

    d = reference_sub.add_parser(
        "derive-host",
        help=(
            "Derive a host reference from an active one minus the contigs flagged"
            " not-host on it, and build its host-filter indexes (host-reference-derive)."
            " Rebuilds each index type the source has, with the source's settings."
        ),
    )
    add_reference_argument(
        d,
        "--source-reference",
        dest="source_reference",
        required=True,
        help="The active host reference to derive from, by name and version.",
    )
    d.add_argument("--name", required=True, help="The derived reference's name")
    d.add_argument("--version", required=True, help="The derived reference's version")
    d.add_argument(
        "--no-rype-index", action="store_true", help="Skip the rype index the source has."
    )
    d.add_argument(
        "--no-minimap2-index",
        action="store_true",
        help="Skip the minimap2 index the source has.",
    )
    d.add_argument("--rype-w", type=int, help="rype window `w` (default: the source's).")
    d.add_argument(
        "--minimap2-preset",
        choices=MINIMAP2_HOST_PRESETS,
        help="minimap2 preset (default: the source's).",
    )
    d.add_argument(
        "--mem-gb",
        type=int,
        help=(
            "Per-run memory floor (GB) for the workflow's SLURM steps, bounded by the"
            " action's ceiling, as `qiita reference load --mem-gb`."
        ),
    )
    d.add_argument(
        "--no-watch",
        action="store_true",
        help="Submit the work_ticket and exit without polling.",
    )
    d.add_argument("--poll-interval", type=float, default=DEFAULT_POLL_INTERVAL_SECONDS)
    d.add_argument("--timeout", type=float, default=DEFAULT_POLL_TIMEOUT_SECONDS)
    d.set_defaults(handler=_handle_derive_host)

    g = reference_sub.add_parser(
        "derive-genome-subset",
        help=(
            "Derive a reference holding only some genomes of an active one (not a host"
            " reference), with no FASTA re-read (reference-genome-subset-derive): its"
            " members are the source's members linked to a named genome."
        ),
    )
    add_reference_argument(
        g,
        "--source-reference",
        dest="source_reference",
        required=True,
        help="The active reference to take genomes from, by name and version.",
    )
    g.add_argument("--name", required=True, help="The derived reference's name")
    g.add_argument("--version", required=True, help="The derived reference's version")
    g.add_argument(
        "--genome-source",
        required=True,
        choices=[s.value for s in GenomeSource],
        help=(
            "The genome source the ids in --genome-list are recorded under (web-of-life"
            " G ids are under genbank)."
        ),
    )
    g.add_argument(
        "--genome-list",
        required=True,
        metavar="FILE",
        help=(
            "The genomes to keep: one id per non-blank line, as `(--genome-source, id)`"
            " names a genome."
        ),
    )
    g.add_argument(
        "--mem-gb",
        type=int,
        help=(
            "Per-run memory floor (GB) for the workflow's SLURM step, bounded by the"
            " action's ceiling, as `qiita reference load --mem-gb`."
        ),
    )
    g.add_argument(
        "--no-watch",
        action="store_true",
        help="Submit the work_ticket and exit without polling.",
    )
    g.add_argument("--poll-interval", type=float, default=DEFAULT_POLL_INTERVAL_SECONDS)
    g.add_argument("--timeout", type=float, default=DEFAULT_POLL_TIMEOUT_SECONDS)
    g.set_defaults(handler=_handle_derive_genome_subset)

    p = reference_sub.add_parser(
        "derivation",
        help=(
            "Show where a derived reference came from and what it holds (the contigs a"
            " host derivation excluded, or how many genomes a genome subset kept) via"
            " GET /reference/{idx}/derivation."
        ),
    )
    add_reference_argument(
        p,
        "--reference",
        dest="reference",
        required=True,
        help="The derived reference, by name and version.",
    )
    p.set_defaults(handler=_handle_derivation)
