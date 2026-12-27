"""References in an API answer named by name and version for a page (`CLAUDE.md`,
"A reference is named by its name and version"), through the shared walk
(`reference_handle_walk`): collect the ids, resolve each distinct one with one
in-process `GET /reference/{idx}`, then substitute.

A reference resolves to `{name, version}`, to None when the API answers 404 (no
reference holds the idx), or to `LOOKUP_FAILED_LABEL` when the lookup failed or
answered something other than a reference row: the three answers the CLI gives.

A page resolves every reference it shows in one call, so each distinct id is
looked up once per page. The lookups of every page request share one bound,
`app.state.reference_lookup_semaphore`.
"""

import asyncio
import logging
from typing import Any

from pydantic import ValidationError
from qiita_common.api_paths import URL_REFERENCE_BY_IDX
from qiita_common.models.reference import ReferenceHandle
from starlette.requests import Request

from ..db import REFERENCE_LOOKUP_CONCURRENCY
from ..reference_handle_walk import (
    LOOKUP_FAILED_LABEL,
    ReferenceHandleValue,
    collect_reference_idxs,
    substitute_reference_handles,
)
from .api_client import call_api

_log = logging.getLogger(__name__)


# `db.REFERENCE_LOOKUP_CONCURRENCY` is the process-wide bound on reference lookups
# running at once, shared by every page request. A ticket list can name hundreds of
# references, so lookups queue here instead of taking the pool from every other
# request. Each lookup is a whole in-process API request whose reads (the token,
# its principal, the terms gate, the reference) run one after another, so a permit
# holds one connection of the request pool at a time. The lookup does not record the
# token's use (`call_api`'s `records_use`): that write runs as a background task
# (`auth.token.schedule_token_use`), which would hold a second connection beside the
# reads and outlive the permit. The page request the lookup serves records the use.
# The pool is sized with room for the bound: see `dispatch.dispatch_cap_fits_pool`.
def build_reference_lookup_semaphore() -> asyncio.Semaphore:
    """The process-wide permit pool every page's reference lookups share; the lifespan
    puts it on `app.state.reference_lookup_semaphore`."""
    return asyncio.Semaphore(REFERENCE_LOOKUP_CONCURRENCY)


async def _resolve_one(request: Request, token: str | None, idx: int) -> ReferenceHandleValue:
    try:
        answer = await call_api(
            request,
            "GET",
            URL_REFERENCE_BY_IDX.format(reference_idx=idx),
            token=token,
            records_use=False,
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
    """Each id's handle, one lookup per id, under the process-wide bound
    (`REFERENCE_LOOKUP_CONCURRENCY`)."""
    permits: asyncio.Semaphore = request.app.state.reference_lookup_semaphore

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
