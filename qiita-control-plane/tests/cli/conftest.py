"""Shared fakes for the CLI tests.

`_stub_post` stands in for the control plane's HTTP surface.

`qiita reference load` and `qiita submit-reads` both go through
`cli.reference_load.upload_file`, so they share the stand-ins for the two
services it talks to: a mocked control-plane REST surface and a fake Flight
client. pyarrow.flight needs a running gRPC server, and tests at this tier
should not spawn one — the fake records the FlightDescriptor.cmd bytes (the
signed DoPut ticket) and returns a canned PutResult, which the CLI then
forwards to /upload/{idx}/done.
"""

from __future__ import annotations

import base64
import json

import httpx
import pytest
from qiita_common.api_paths import (
    URL_AUTH_WHOAMI,
    URL_REFERENCE_PREFIX,
    URL_UPLOAD_PREFIX,
    URL_WORK_TICKET_PREFIX,
)
from qiita_common.models import TermsResponse

from qiita_control_plane.cli import _common, _reference_handle, _terms
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV

# The (name, version) the faked reference lookups give reference N: a test names
# reference 7 on the command line as `--reference ref-7 1`.
FAKE_REFERENCE_VERSION = "1"


def fake_reference(idx: int) -> list[str]:
    """The `NAME VERSION` argv pair naming reference `idx` under `fake_reference_handles`."""
    return [f"ref-{idx}", FAKE_REFERENCE_VERSION]


def fake_reference_handle(idx: int) -> dict[str, str]:
    """The `{name, version}` the user CLI prints for reference `idx`."""
    return {"name": f"ref-{idx}", "version": FAKE_REFERENCE_VERSION}


@pytest.fixture(autouse=True)
def no_ambient_token(monkeypatch, tmp_path):
    """Start each test with no PAT: neither `$QIITA_TOKEN` nor a token file at the
    default path. Without this a test passes on a machine that has a token and
    fails on CI, which has none. A test that needs one sets `$QIITA_TOKEN`."""
    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    monkeypatch.setattr(_common, "TOKEN_FILE_DEFAULT", tmp_path / "no-token")


# What the faked `GET /api/v1/terms` answers.
FAKE_TERMS = TermsResponse(
    version="test-1",
    terms_url="https://qiita.test/terms",
    terms="The test terms body.\n\nIts second paragraph.",
    abs_statement="I confirm the test statement.",
    data_user_notice="The test notice for data users.",
)


@pytest.fixture(autouse=True)
def fake_terms(monkeypatch):
    """Answer `_terms.fetch_terms` without HTTP, so a command that writes the
    data-user notice beside its output (`qiita assembly export`, `qiita
    feature-table build`) reaches its own calls. The CLI's terms tests exercise the
    real fetch."""
    monkeypatch.setattr(_terms, "fetch_terms", lambda base_url: FAKE_TERMS)


@pytest.fixture(autouse=True)
def fake_reference_handles(monkeypatch):
    """Answer the user CLI's reference lookups without HTTP: `ref-N 1` is reference
    N, and reference N prints as `fake_reference_handle(N)`. The tests' HTTP stubs
    then see only the calls the command itself makes. `test__reference_handle.py`
    overrides this fixture to exercise the real lookups."""

    def lookup(base_url, token, name, version):
        if not name.startswith("ref-") or version != FAKE_REFERENCE_VERSION:
            return None
        return int(name.removeprefix("ref-"))

    monkeypatch.setattr(_reference_handle, "lookup_reference_idx", lookup)
    monkeypatch.setattr(
        _reference_handle.ReferenceHandles,
        "handle",
        lambda self, reference_idx: fake_reference_handle(reference_idx),
    )


class _FakeWriter:
    def __init__(self):
        self.batches = []
        self.done = False
        self.closed = False

    def write_batch(self, batch):
        self.batches.append(batch)

    def done_writing(self):
        self.done = True

    def close(self):
        self.closed = True


class _FakeReader:
    def __init__(self, put_metadata_bytes: bytes):
        self._payload = put_metadata_bytes

    def read(self):
        # pyarrow exposes the metadata as a Buffer-like — for the CLI's
        # use, returning the raw bytes object works because the helper
        # wraps `bytes(put_metadata)` before decoding.
        return self._payload


class FakeFlightClient:
    """Records each DoPut invocation and returns a scripted PutResult.
    The CLI calls `client.do_put(descriptor, schema)` → (writer, reader);
    we capture the ticket bytes from descriptor.cmd and return canned
    metadata."""

    def __init__(self):
        self.calls: list[bytes] = []
        # `responses` is a list of (upload_idx, sha256) tuples consumed
        # in order, one per do_put call. Empty → the CLI's invariant
        # check (put_body['upload_idx'] == upload_idx) drives the value.
        self.responses: list[dict] = []
        self._next_upload_idx = 1

    def queue_response(self, upload_idx: int, *, sha256: str = "a" * 64, row_count: int = 1):
        self.responses.append(
            {
                "upload_idx": upload_idx,
                "sha256": sha256,
                "row_count": row_count,
                "bytes_received": 1024,
            }
        )

    def do_put(self, descriptor, schema):
        self.calls.append(bytes(descriptor.command))
        if not self.responses:
            raise RuntimeError("FakeFlightClient: no scripted response remaining")
        body = self.responses.pop(0)
        return _FakeWriter(), _FakeReader(json.dumps(body).encode())

    def close(self):
        pass


@pytest.fixture
def upload_state():
    """Track minted slots: maps upload_idx → status. Lets the route
    fixture transition pending → ready on /done."""
    return {"next_idx": 100, "slots": {}}


@pytest.fixture
def reference_state():
    """Controls the `is_host` the mock GET /reference/{idx} reports — used by
    the `--host` + `reference_idx` (`--resume`) bind-path verification tests. Default
    false; tests that bind to a host reference flip it to true."""
    return {"is_host": False}


@pytest.fixture
def cp_transport(upload_state, reference_state):
    """Mock the CP REST surface the CLI hits: POST /reference,
    GET /reference/{idx}, POST /upload, POST /upload/{idx}/done,
    POST /work-ticket, GET /work-ticket/{idx}. Returns the AsyncTransport +
    the captured call log."""
    calls: list[tuple[str, str, dict | None]] = []
    work_tickets: dict[int, dict] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        path = request.url.path
        if path == URL_REFERENCE_PREFIX and request.method == "POST":
            return httpx.Response(
                201,
                json={
                    "reference_idx": 999,
                    "name": body["name"],
                    "version": body["version"],
                    "kind": body["kind"],
                    "status": "pending",
                    "created_by_idx": 1,
                    "created_at": "2026-05-20T00:00:00Z",
                },
            )
        if path.startswith(f"{URL_REFERENCE_PREFIX}/") and request.method == "GET":
            ref_idx = int(path.split("/")[-1])
            return httpx.Response(
                200,
                json={
                    "reference_idx": ref_idx,
                    "name": "existing",
                    "version": "1.0",
                    "kind": "sequence_reference",
                    "status": "active",
                    "is_host": reference_state["is_host"],
                    "created_by_idx": 1,
                    "created_at": "2026-05-20T00:00:00Z",
                },
            )
        if path == URL_UPLOAD_PREFIX and request.method == "POST":
            upload_idx = upload_state["next_idx"]
            upload_state["next_idx"] += 1
            upload_state["slots"][upload_idx] = "pending"
            # Token bytes mimic the CP's signed payload shape; the fake
            # flight client doesn't verify, just records.
            ticket_bytes = f"signed-ticket-for-{upload_idx}".encode()
            return httpx.Response(
                201,
                json={
                    "upload_idx": upload_idx,
                    "doput_ticket": base64.b64encode(ticket_bytes).decode(),
                },
            )
        if path.startswith(f"{URL_UPLOAD_PREFIX}/") and path.endswith("/done"):
            upload_idx = int(path.split("/")[-2])
            upload_state["slots"][upload_idx] = "ready"
            return httpx.Response(
                200,
                json={
                    "upload_idx": upload_idx,
                    "status": "ready",
                    "sha256": body["sha256"],
                    "row_count": body["row_count"],
                    "bytes_received": body["bytes_received"],
                    "created_by_idx": 1,
                    "created_at": "2026-05-20T00:00:00Z",
                    "completed_at": "2026-05-20T00:00:01Z",
                },
            )
        if path == URL_WORK_TICKET_PREFIX and request.method == "POST":
            idx = 4242
            work_tickets[idx] = {"work_ticket_idx": idx, "state": "completed"}
            return httpx.Response(202, json={"work_ticket_idx": idx, "state": "pending"})
        if path.startswith(f"{URL_WORK_TICKET_PREFIX}/") and request.method == "GET":
            idx = int(path.split("/")[-1])
            return httpx.Response(200, json=work_tickets.get(idx, {"state": "completed"}))
        return httpx.Response(404, text=f"unhandled mock path: {request.method} {path}")

    transport = httpx.MockTransport(handler)
    return transport, calls


def fail_first_work_ticket_poll(transport: httpx.MockTransport, status: int) -> list[int]:
    """Wrap `cp_transport` so the first GET /work-ticket/{idx} fails as a
    restarting control plane would: answers `status`, or with 0 raises
    `ConnectError`. Every later poll goes through. Returns the list that the
    wrapper appends each poll's status to."""
    inner = transport.handler
    polls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        is_poll = request.method == "GET" and request.url.path.startswith(
            f"{URL_WORK_TICKET_PREFIX}/"
        )
        if is_poll and not polls:
            polls.append(status)
            if status == 0:
                raise httpx.ConnectError("connection refused", request=request)
            return httpx.Response(status, text="control plane restarting")
        resp = inner(request)
        if is_poll:
            polls.append(resp.status_code)
        return resp

    transport.handler = handler
    return polls


def genome_map_table(entries):
    """A genome map's fixture entries as a typed Arrow table, `GenomeMapEntry`'s four
    columns. Fixtures stay dicts because that is what a person reads; this is the
    single place they become Arrow, so the CLI test modules cannot disagree about it.
    The streams the client reads carry only `feature_idx` and `genome_idx`.
    """
    import pyarrow as pa

    schema = pa.schema(
        [
            ("feature_idx", pa.int64()),
            ("genome_idx", pa.int64()),
            ("source", pa.string()),
            ("source_id", pa.string()),
        ]
    )
    return pa.Table.from_pylist(list(entries), schema=schema)


def _stub_post(
    monkeypatch,
    captured: dict,
    *,
    response_json: dict,
    status: int = 201,
    whoami_idx: int | None = None,
    response_headers: dict | None = None,
    responses_by_url: dict[str, dict] | None = None,
):
    """Patch `_common.httpx.request` to capture every call and return canned
    responses. Each call appends to `captured['requests']` (full list); the
    last call's fields also land flat on `captured` (method/url/json/auth)
    so single-call tests can assert on `captured['url']` etc. without
    indexing.

    When `whoami_idx` is supplied, a GET to `/auth/whoami` returns
    `{"kind": "human", "principal_idx": whoami_idx}`; supply it when the code
    under test calls whoami. A request whose URL ends with a key of
    `responses_by_url` returns that key's body; every other request returns
    `response_json`. Both carry HTTP `status`.
    """
    captured.setdefault("requests", [])

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        record = {
            "method": method,
            "url": url,
            "auth": headers["Authorization"],
            "json": json,
            "params": params,
        }
        captured["requests"].append(record)
        # Flat-shape mirror — last-wins so single-POST tests read the POST,
        # whoami-then-POST tests still see the POST as the "current" record.
        captured.update(record)
        if url.endswith(URL_AUTH_WHOAMI):
            assert whoami_idx is not None, (
                "test triggered whoami without supplying whoami_idx in the stub"
            )
            return httpx.Response(
                200,
                json={"kind": "human", "principal_idx": whoami_idx},
                request=httpx.Request(method, url),
            )
        body = next(
            (body for suffix, body in (responses_by_url or {}).items() if url.endswith(suffix)),
            response_json,
        )
        return httpx.Response(
            status,
            json=body,
            headers=response_headers,
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")


def fake_assembly_genome_reads(monkeypatch, ftc, maps, scores, *, record=None):
    """Replace the client's assembly genome-map mint, and return the Flight readers
    its tickets name, to add to a `_FakeFlightClient`'s.

    `maps` maps `(prep_sample_idx, processing_idx)` to genome-map entries (dicts with
    `feature_idx` and `genome_idx`); a key it lacks answers 404, as a run that
    assembled nothing does. `scores(genome_idx)` is `(completeness, contamination)`,
    or None for a genome with no `bin_quality` row. `record`, when given, collects each
    minted key.
    """
    import base64

    import httpx
    import pyarrow as pa
    from qiita_common.models import AssemblyGenomeMapTicketResponse

    def ticket(kind, key):
        return f"denovo-{kind}-{key[0]}-{key[1]}".encode()

    def mint(base_url, token, *, prep_sample_idx, processing_idx):
        key = (prep_sample_idx, processing_idx)
        if record is not None:
            record.append(key)
        if key not in maps:
            raise httpx.HTTPStatusError(
                "no contigs",
                request=httpx.Request("POST", "http://cp"),
                response=httpx.Response(404),
            )
        return AssemblyGenomeMapTicketResponse(
            genome_map_ticket=base64.b64encode(ticket("map", key)).decode(),
            genome_quality_ticket=base64.b64encode(ticket("quality", key)).decode(),
        )

    monkeypatch.setattr(ftc, "_mint_assembly_genome_tickets", mint)

    def reader(table):
        return lambda: pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

    readers = {}
    for key, entries in maps.items():
        genome_map = pa.table(
            {
                "feature_idx": pa.array([e["feature_idx"] for e in entries], pa.int64()),
                "genome_idx": pa.array([e["genome_idx"] for e in entries], pa.int64()),
            }
        )
        scored = {
            g: scores(g)
            for g in sorted({e["genome_idx"] for e in entries if e["genome_idx"] is not None})
            if scores(g) is not None
        }
        quality = pa.table(
            {
                "prep_sample_idx": pa.array([key[0]] * len(scored), pa.int64()),
                "genome_idx": pa.array(list(scored), pa.int64()),
                "completeness": pa.array([c for c, _ in scored.values()], pa.float64()),
                "contamination": pa.array([x for _, x in scored.values()], pa.float64()),
            }
        )
        readers[ticket("map", key)] = reader(genome_map)
        readers[ticket("quality", key)] = reader(quality)
    return readers
