"""Reading a page form's body, with limits on its size and its field count.

Starlette's `Request.form()` limits a form's field and file count and each field's
size, but not the size of the whole body, which it reads from the request's stream
as it parses (Starlette 1.11.2, `Request._get_form`). Page forms read their body
here instead: `read_bounded_body` reads it from the stream once, at most
`max_body_bytes` bytes, and `parse_form_body` parses those bytes with Starlette's
own parsers (python-multipart underneath), at most `max_fields` fields and no file.
Because the bytes are kept, the pages' CSRF check (`csrf`) reads the body before
routing and hands the same bytes to the route, which parses them again with its own
field limit. A body beyond a limit answers the 400 page.
"""

from collections.abc import AsyncGenerator

from fastapi import HTTPException
from python_multipart.multipart import parse_options_header
from starlette.datastructures import FormData, Headers
from starlette.formparsers import FormParser, MultiPartException, MultiPartParser
from starlette.requests import Request

FORM_URLENCODED = b"application/x-www-form-urlencoded"
FORM_MULTIPART = b"multipart/form-data"

# A page form carries a few short choices and a 43-character CSRF value; a body
# longer than this is not one of the pages' forms.
DEFAULT_MAX_BODY_BYTES = 16 * 1024


def _refuse(detail: str) -> HTTPException:
    return HTTPException(status_code=400, detail=detail)


async def read_bounded_body(
    request: Request, max_body_bytes: int = DEFAULT_MAX_BODY_BYTES
) -> bytes:
    """The request body, refused as soon as it is longer than the limit, whether
    or not it declares a `Content-Length`."""
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > max_body_bytes:
        raise _refuse(f"form body is longer than {max_body_bytes} bytes")
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > max_body_bytes:
            raise _refuse(f"form body is longer than {max_body_bytes} bytes")
        chunks.append(chunk)
    return b"".join(chunks)


async def _replay(body: bytes) -> AsyncGenerator[bytes]:
    yield body
    yield b""


async def read_page_form(
    request: Request, *, max_fields: int, max_body_bytes: int = DEFAULT_MAX_BODY_BYTES
) -> FormData:
    """The form a page posted; raises a 400 `HTTPException` for a body over
    `max_body_bytes`, more than `max_fields` fields, a file part (`max_files=0`:
    the multipart parser refuses it), or a content type that is not a form."""
    _require_form_content_type(request.headers)
    body = await read_bounded_body(request, max_body_bytes)
    return await parse_form_body(request.headers, body, max_fields=max_fields)


def is_form(headers: Headers) -> bool:
    """Whether the request declares a form body (urlencoded or multipart)."""
    content_type, _ = parse_options_header(headers.get("content-type"))
    return content_type in (FORM_URLENCODED, FORM_MULTIPART)


def _require_form_content_type(headers: Headers) -> bytes:
    content_type, _ = parse_options_header(headers.get("content-type"))
    if content_type not in (FORM_URLENCODED, FORM_MULTIPART):
        raise _refuse("the body is not a form")
    return content_type


async def parse_form_body(headers: Headers, body: bytes, *, max_fields: int) -> FormData:
    """Parse a form body already read (`read_bounded_body`), with the limits of
    `read_page_form`."""
    content_type = _require_form_content_type(headers)
    try:
        if content_type == FORM_URLENCODED:
            return await FormParser(headers, _replay(body), max_fields=max_fields).parse()
        return await MultiPartParser(
            headers, _replay(body), max_files=0, max_fields=max_fields
        ).parse()
    except MultiPartException as exc:
        raise _refuse(exc.message) from exc
