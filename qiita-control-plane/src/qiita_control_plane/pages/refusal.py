"""What a page shows for an API call that refused a form: our message, and the
server's own reason beside it, shown untranslated. Every page that posts a form to
the API builds its refusal from these (the ticket, study and Settings pages)."""

import json
from dataclasses import dataclass
from typing import Any

from markupsafe import Markup

from .api_client import ApiAnswer


@dataclass(frozen=True)
class Refusal:
    """A page message for an API refusal: our wording, and the server's text shown
    untranslated beside it (None when it sent none)."""

    message: Markup
    server_text: str | None


def answer_detail(answer: ApiAnswer) -> Any:
    """The body's `detail`, whatever its shape, or None."""
    return answer.body.get("detail") if isinstance(answer.body, dict) else None


def server_text(answer: ApiAnswer) -> str | None:
    """The server's reason, in each shape a route the pages post to can send it:
    - a string `detail`, as it is;
    - an object `detail`: its `reason`, then its inner `detail` (the reap message),
      then its `refused` (a string, or an object shown as JSON), then its
      `missing_scopes`;
    - a request validation error's list: one `<field>: <message>` line per entry."""
    detail = answer_detail(answer)
    if isinstance(detail, str):
        return detail
    if isinstance(detail, list):
        return _validation_text(detail)
    if not isinstance(detail, dict):
        return None
    parts = [str(detail["reason"])] if "reason" in detail else []
    inner = detail.get("detail")
    if isinstance(inner, str):
        parts.append(inner)
    refused = detail.get("refused")
    if isinstance(refused, str):
        parts.append(refused)
    elif refused is not None:
        parts.append(json.dumps(refused, indent=2, ensure_ascii=False))
    missing = detail.get("missing_scopes")
    if isinstance(missing, list):
        parts.append(", ".join(str(scope) for scope in missing))
    return "\n".join(parts) if parts else None


def _validation_text(errors: list[Any]) -> str | None:
    """A 422 validation `detail` (FastAPI's list of `{loc, msg, ...}`) as lines naming
    the field (the `loc` after `body` or `query`) and the message."""
    lines = []
    for error in errors:
        if not isinstance(error, dict) or not isinstance(error.get("msg"), str):
            continue
        loc = [str(part) for part in error.get("loc", []) if part not in ("body", "query", "path")]
        lines.append(f"{'.'.join(loc)}: {error['msg']}" if loc else error["msg"])
    return "\n".join(lines) if lines else None
