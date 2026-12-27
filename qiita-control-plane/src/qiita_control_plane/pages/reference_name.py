"""References in an API answer named by name and version for a page (`CLAUDE.md`,
"A reference is named by its name and version"), through the shared walk
(`reference_handle_walk`): collect the ids, resolve each distinct one with one
in-process `GET /reference/{idx}`, then substitute.

A reference resolves to `{name, version}`, to None when the API answers 404 (no
reference holds the idx), or to `LOOKUP_FAILED_LABEL` when the lookup failed or
answered something other than a reference row: the three answers the CLI gives.

A page resolves every reference it shows in one call, so each distinct id is
looked up once per page.
"""

import asyncio
import logging
from typing import Any

from pydantic import ValidationError
from qiita_common.api_paths import URL_REFERENCE_BY_IDX
from qiita_common.models.reference import ReferenceHandle
from starlette.requests import Request

from ..reference_handle_walk import (
    LOOKUP_FAILED_LABEL,
    ReferenceHandleValue,
    collect_reference_idxs,
    substitute_reference_handles,
)
from .api_client import call_api

_log = logging.getLogger(__name__)

# How many of one page's reference lookups run at once. Each is a whole in-process
# API request whose reference read takes a connection from the request pool, which
# is as small as `db.PRODUCTION_POOL_FLOOR`; a ticket list can name hundreds of
# references, so a page's lookups queue here instead of taking the pool from every
# other request.
REFERENCE_LOOKUP_CONCURRENCY = 4


async def _resolve_one(request: Request, token: str | None, idx: int) -> ReferenceHandleValue:
    try:
        answer = await call_api(
            request, "GET", URL_REFERENCE_BY_IDX.format(reference_idx=idx), token=token
        )
    except Exception:
        _log.exception("reference %s: the in-process lookup raised", idx)
        return LOOKUP_FAILED_LABEL
    if answer.status_code == 404:
        return None
    if not answer.ok or not isinstance(answer.body, dict):
        _log.warning("reference %s: the lookup answered %s", idx, answer.status_code)
        return LOOKUP_FAILED_LABEL
    try:
        handle = ReferenceHandle(name=answer.body["name"], version=answer.body["version"])
    except KeyError, ValidationError:
        _log.warning("reference %s: the lookup answered something other than a reference", idx)
        return LOOKUP_FAILED_LABEL
    return handle.model_dump()


async def resolve_reference_handles(
    request: Request, token: str | None, ids: set[int]
) -> dict[int, ReferenceHandleValue]:
    """Each id's handle, one lookup per id, at most `REFERENCE_LOOKUP_CONCURRENCY`
    at once."""
    permits = asyncio.Semaphore(REFERENCE_LOOKUP_CONCURRENCY)

    async def bounded(idx: int) -> ReferenceHandleValue:
        async with permits:
            return await _resolve_one(request, token, idx)

    ordered = sorted(ids)
    resolved = await asyncio.gather(*(bounded(idx) for idx in ordered))
    return dict(zip(ordered, resolved, strict=True))


async def with_reference_names(request: Request, token: str | None, body: Any) -> Any:
    """`body` with every `reference_idx` or `*_reference_idx` key replaced by the key
    without `_idx`, holding the reference's handle
    (`reference_handle_walk.substitute_reference_handles`)."""
    ids = collect_reference_idxs(body)
    if not ids:
        return body
    return substitute_reference_handles(body, await resolve_reference_handles(request, token, ids))
