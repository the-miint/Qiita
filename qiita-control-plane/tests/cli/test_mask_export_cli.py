"""Tests for `qiita mask export`: a signed-in caller's export of masked reads to
per-prep_sample files.

The control plane is a fake `httpx.request` serving the two export routes
(`_fake_masked_export_http`), and the data plane a fake `pyarrow.flight.FlightClient`.
Fixture rosters key their samples by `prep_sample_idx`, which is only the fakes' own
key: the wire between the CLI and the fake carries public handles alone.
"""

from pathlib import Path

import httpx
import pytest
from qiita_common.api_paths import URL_READ_MASKED_EXPORT, URL_READ_MASKED_EXPORT_TICKET
from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER
from qiita_common.models import (
    AS_OF_SCOPE,
    DefinitionGroupRefusal,
    DefinitionKind,
    SampleResolutionReason,
    SampleResolutionState,
)
from qiita_common.testing.flight import DoGetStream

from qiita_control_plane.cli import _terms
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.repositories.block import MASK_SAMPLE_INVALIDATED

from .conftest import FAKE_TERMS

# ---------------------------------------------------------------------------
# mask export (parquet path)
# ---------------------------------------------------------------------------


class _FakeFlightResult:
    """Stands in for a pyarrow Flight DoAction result: `.body.to_pybytes()`
    yields the JSON bytes the CLI parses (here, `{"count": N}`)."""

    class _Buf:
        def __init__(self, payload: bytes):
            self._payload = payload

        def to_pybytes(self) -> bytes:
            return self._payload

    def __init__(self, payload: bytes):
        self.body = self._Buf(payload)


def _fake_flight_client_class(tables_by_prep, counts_by_prep=None):
    """Build a fake pyarrow.flight.FlightClient class whose do_get returns the
    queued table for the prep_sample_idx encoded in the (fake) ticket. The
    monkeypatched ticket endpoint encodes {"prep_sample_idx": N} as the ticket
    bytes, so the fake maps a DoGet back to its prep_sample without real signing.

    The stream ends with the row count, and do_action serves the `count_doget`
    probe with `{"count": N}`, both for the ticket's prep: N is from
    `counts_by_prep` when given (a data plane whose rows differ from what's on
    disk, or from what reached the client) else the queued table's row count (the
    consistent "nothing changed" case)."""
    import json as _json

    def _count(prep):
        if counts_by_prep is not None and prep in counts_by_prep:
            return counts_by_prep[prep]
        return tables_by_prep[prep].num_rows

    class _FakeFlightClient:
        # Every constructed instance is recorded so a test can read back the
        # FlightCallOptions the CLI passed to do_get (buffer-alignment fix) and
        # which preps were streamed vs. only counted.
        instances: list = []

        def __init__(self, url):
            self.url = url
            self.do_get_calls = []
            self.do_get_options = []
            self.do_action_calls = []
            _FakeFlightClient.instances.append(self)

        def do_get(self, ticket, options=None):
            prep = _json.loads(bytes(ticket.ticket))["prep_sample_idx"]
            self.do_get_calls.append(prep)
            self.do_get_options.append(options)
            return DoGetStream(tables_by_prep[prep], sent=_count(prep))

        def do_action(self, action, options=None):
            assert action.type == "count_doget"
            prep = _json.loads(action.body.to_pybytes())["prep_sample_idx"]
            self.do_action_calls.append(prep)
            return [_FakeFlightResult(_json.dumps({"count": _count(prep)}).encode())]

        def close(self):
            pass

    _FakeFlightClient.instances = []
    return _FakeFlightClient


def _mask_handle(mask_idx: int) -> str:
    """The fake mask mint's handle for `mask_idx`."""
    return f"QP{900 + mask_idx}"


def _sample_handle(prep_sample_idx: int) -> str:
    """The fake per-sample mint's handle for `prep_sample_idx`."""
    return f"QM{500 + prep_sample_idx}"


def _resolution(prep_sample_idx: int, state, definition_idx, reason=None, ticket=None) -> dict:
    """A roster row's `resolution`, as the route serves it."""
    return {
        "prep_sample_idx": prep_sample_idx,
        "definition_kind": DefinitionKind.MASK.value,
        "state": state.value,
        "definition_idx": definition_idx,
        "reason": None if reason is None else reason.value,
        "work_ticket_idx": ticket,
    }


def _biosample_handle(prep_sample_idx: int) -> str:
    """The fake roster's `QB` for the biosample of `prep_sample_idx`."""
    return f"QB{700 + prep_sample_idx}"


def _prep_sample_handle(prep_sample_idx: int) -> str:
    """The fake roster's `QL` for `prep_sample_idx`."""
    return f"QL{600 + prep_sample_idx}"


def _public_resolution(state, definition_idx, reason=None) -> dict:
    """A resolution as the ticket route's 409 serves it: without the prep_sample's idx
    or a work ticket's."""
    return {
        "definition_kind": DefinitionKind.MASK.value,
        "state": state.value,
        "definition_idx": definition_idx,
        "reason": None if reason is None else reason.value,
    }


def _fake_masked_export_http(roster):
    """A fake httpx.request serving the export routes from a fixture roster.

    A fixture prep_sample without a `resolution` is processed under the named mask. The
    roster GET names each processed sample by `_sample_handle` (its `QM`),
    `_mask_handle` of the mask it resolved to (its `QP`), `_prep_sample_handle` and
    `_biosample_handle`, and lists the rest in `left_out` with their state and reason.
    The ticket POST maps the `QM` back to its `(prep_sample_idx, mask_idx)` pair and
    encodes it as the ticket bytes, which the fake Flight client reads.

    The returned function carries `pairs` (QM -> pair), `tickets` (the pair of each
    ticket POST, in order) and `requests` (each request's method and URL, in order)."""
    import base64 as _b64
    import json as _json

    samples, left_out = [], []
    pairs: dict[str, tuple[int, int]] = {}
    for s in roster["samples"]:
        ps = s["prep_sample_idx"]
        resolution = s.get("resolution") or _resolution(
            ps, SampleResolutionState.PROCESSED, roster["mask_idx"]
        )
        names = {
            "export_prep_sample_id": _prep_sample_handle(ps),
            "biosample_export_entity_id": _biosample_handle(ps),
            "biosample_accession": s["biosample_accession"],
        }
        if resolution["state"] == SampleResolutionState.PROCESSED.value:
            pairs[_sample_handle(ps)] = (ps, resolution["definition_idx"])
            samples.append(
                {
                    "export_id": _sample_handle(ps),
                    "export_processing_id": _mask_handle(resolution["definition_idx"]),
                    **names,
                }
            )
        else:
            left_out.append({**names, "state": resolution["state"], "reason": resolution["reason"]})
    served = {
        "mask_idx": roster["mask_idx"],
        "group": roster.get("group", [roster["mask_idx"]]),
        "samples": samples,
        "left_out": left_out,
        "missing": roster.get("missing", []),
        "deprecated": roster.get("deprecated", False),
        "deprecation_reason": roster.get("deprecation_reason"),
        "decisions": roster.get("decisions", ROSTER_DECISIONS),
    }
    tickets: list[tuple[int, int]] = []
    requests: list[tuple[str, str]] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        requests.append((method, url))
        request = httpx.Request(method, url)
        if method == "GET" and url.endswith(URL_READ_MASKED_EXPORT):
            return httpx.Response(200, json=served, request=request)
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            pair = pairs[json["export_id"]]
            tickets.append(pair)
            tok = _b64.b64encode(
                _json.dumps({"prep_sample_idx": pair[0], "mask_idx": pair[1]}).encode()
            ).decode()
            return httpx.Response(201, json={"ticket": tok}, request=request)
        return httpx.Response(404, request=request)

    fake_request.pairs = pairs
    fake_request.tickets = tickets
    fake_request.requests = requests
    return fake_request


def test_mask_export_writes_parquet_per_prep_sample(monkeypatch, tmp_path):
    """Happy path: one <accession>.<export_id>.parquet per prep_sample, with the
    streamed rows, written 0600."""
    import duckdb
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    tables = {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0

    # Parquet streams straight to a ParquetWriter (no DuckDB/Acero), so it asks
    # for no buffer realignment — only the fastq path needs that. Asserted on the
    # option's value rather than on the options object being `None`: since
    # `--compress` arrived, call options are always constructed (an empty header
    # list plus no read_options, which is wire-equivalent to passing nothing) so
    # that the two independent knobs cannot drop each other.
    import pyarrow.ipc as _ipc

    for opt in fake_cls.instances[0].do_get_options:
        assert opt.read_options.ensure_alignment == _ipc.Alignment.Any
        assert opt.headers == []

    f_a = out_dir / "SAMN_A.QM542.parquet"
    f_b = out_dir / "SAMN_B.QM543.parquet"
    assert f_a.is_file() and f_b.is_file()
    assert (f_a.stat().st_mode & 0o777) == 0o600
    rows_a = (
        duckdb.connect(":memory:")
        .execute(f"SELECT read_id FROM read_parquet('{f_a}') ORDER BY read_id")
        .fetchall()
    )
    assert [r[0] for r in rows_a] == ["rA0", "rA1"]
    n_b = (
        duckdb.connect(":memory:")
        .execute(f"SELECT count(*) FROM read_parquet('{f_b}')")
        .fetchone()[0]
    )
    assert n_b == 1
    # No .partial temp files left behind.
    assert sorted(p.suffix for p in out_dir.iterdir()) == [".json", ".parquet", ".parquet", ".txt"]
    assert (out_dir / "notice.txt").read_text() == _terms.data_user_notice_text(FAKE_TERMS)


# The text pyarrow gives a parquet export whose data plane went away mid-stream
# (measured against a SIGKILLed data plane: the reader raised OSError with this).
_STREAM_DROPPED = (
    "Flight returned unavailable error, with message: recvmsg:Connection reset by peer. "
    "gRPC client debug context: UNKNOWN:Error received from peer"
)


def _failing_then_serving_client(tables, failures_by_prep, exc_factory):
    """A fake FlightClient whose DoGet for a prep in `failures_by_prep` streams one
    batch and then raises `exc_factory()`, that many times, before serving it whole."""
    import pyarrow as pa

    base = _fake_flight_client_class(tables)
    remaining = dict(failures_by_prep)

    def _failing(table):
        batches = table.to_batches(max_chunksize=1)

        def gen():
            yield batches[0]
            raise exc_factory()

        return DoGetStream(pa.RecordBatchReader.from_batches(table.schema, gen()))

    class _Client(base):
        def do_get(self, ticket, options=None):
            stream = super().do_get(ticket, options)
            prep = self.do_get_calls[-1]
            if remaining.get(prep, 0) > 0:
                remaining[prep] -= 1
                return _failing(tables[prep])
            return stream

    return _Client


def _run_parquet_export(cli, out_dir, *extra):
    return cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
            *extra,
        ]
    )


def _two_sample_export(monkeypatch, tickets):
    import pyarrow as pa
    from qiita_common.api_paths import URL_READ_MASKED_EXPORT_TICKET

    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    served = _fake_masked_export_http(roster)

    def counting_request(method, url, **kw):
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            tickets.append(served.pairs[kw["json"]["export_id"]][0])
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", counting_request)
    return {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }


def test_mask_export_retries_a_prep_sample_whose_stream_dropped(monkeypatch, tmp_path):
    """A data plane that goes away mid-stream (a restart) fails that prep_sample's
    attempt; the export mints a fresh ticket and exports it again from the start, and
    the export finishes with every file whole."""
    import duckdb

    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user import mask_export

    tickets: list[int] = []
    tables = _two_sample_export(monkeypatch, tickets)
    monkeypatch.setattr(mask_export.time, "sleep", lambda _s: None)
    client = _failing_then_serving_client(tables, {42: 2}, lambda: OSError(_STREAM_DROPPED))
    monkeypatch.setattr("pyarrow.flight.FlightClient", client)

    out_dir = tmp_path / "exp"
    assert _run_parquet_export(cli, out_dir) == 0
    assert client.instances[0].do_get_calls == [42, 42, 42, 43]
    assert tickets == [42, 42, 42, 43]
    f_a = out_dir / "SAMN_A.QM542.parquet"
    n = duckdb.connect(":memory:").execute(f"SELECT count(*) FROM read_parquet('{f_a}')")
    assert n.fetchone()[0] == 2
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.parquet",
        "SAMN_B.QM543.parquet",
        "masked-read-export.manifest.json",
        "notice.txt",
    ]


def test_mask_export_does_not_retry_a_failure_of_its_own(monkeypatch, tmp_path, capsys):
    """An error that is not a service being unreachable fails the export on its first
    attempt, as before."""
    from qiita_control_plane.cli import user as cli

    tickets: list[int] = []
    tables = _two_sample_export(monkeypatch, tickets)
    client = _failing_then_serving_client(
        tables, {42: 1}, lambda: OSError(28, "No space left on device")
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", client)

    out_dir = tmp_path / "exp"
    assert _run_parquet_export(cli, out_dir) == 1
    assert client.instances[0].do_get_calls == [42]
    assert "No space left on device" in capsys.readouterr().err
    assert [p.name for p in out_dir.iterdir()] == [_terms.NOTICE_FILENAME]


def test_mask_export_gives_up_after_retry_seconds(monkeypatch, tmp_path, capsys):
    """With the retry window spent, a transient failure fails the export, and the
    prep_sample being written leaves no file; the notice, written once its ticket was
    granted, stays."""
    from qiita_control_plane.cli import user as cli

    tickets: list[int] = []
    tables = _two_sample_export(monkeypatch, tickets)
    client = _failing_then_serving_client(tables, {42: 1}, lambda: OSError(_STREAM_DROPPED))
    monkeypatch.setattr("pyarrow.flight.FlightClient", client)

    out_dir = tmp_path / "exp"
    assert _run_parquet_export(cli, out_dir, "--retry-seconds", "0") == 1
    assert client.instances[0].do_get_calls == [42]
    assert "Connection reset by peer" in capsys.readouterr().err
    assert [p.name for p in out_dir.iterdir()] == [_terms.NOTICE_FILENAME]


@pytest.mark.parametrize("value", ["-1", "nan", "inf", "abc"])
def test_mask_export_refuses_a_retry_window_that_is_not_finite_or_is_negative(
    tmp_path, capsys, value
):
    from qiita_control_plane.cli import user as cli

    with pytest.raises(SystemExit) as exc:
        _run_parquet_export(cli, tmp_path / "exp", "--retry-seconds", value)
    assert exc.value.code == 2
    assert "must be a finite number >= 0" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("make_exc", "transient"),
    [
        (lambda r: httpx.ConnectError("Connection refused", request=r), True),
        (
            lambda r: httpx.HTTPStatusError(
                "bad gateway", request=r, response=httpx.Response(502, request=r)
            ),
            True,
        ),
        (
            lambda r: httpx.HTTPStatusError(
                "conflict", request=r, response=httpx.Response(409, request=r)
            ),
            False,
        ),
        (lambda r: OSError(_STREAM_DROPPED), True),
        (lambda r: OSError(28, "No space left on device"), False),
        # The fastq path's COPY over a dropped stream (measured, as for the OSError).
        (
            lambda r: __import__("duckdb").InvalidInputException(f"arrow_scan: {_STREAM_DROPPED}"),
            True,
        ),
        (lambda r: RuntimeError(_STREAM_DROPPED), False),
    ],
)
def test_export_failure_is_transient(make_exc, transient):
    """Which failures restart a prep_sample's export: a service unreachable, by type
    and then by text, and nothing raised as a plain bug."""
    from qiita_control_plane.cli.user.mask_export import _export_failure_is_transient

    assert _export_failure_is_transient(make_exc(httpx.Request("POST", "http://cp"))) is transient


def test_mask_export_empty_prep_sample_parquet(monkeypatch, tmp_path):
    """A prep_sample with zero masked reads → a valid empty `<stem>.parquet`. The
    ParquetWriter is opened from `reader.schema`, so even a zero-batch stream
    produces a schema-carrying file (no crash, no missing output)."""
    import duckdb
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    empty = pa.table(
        {"read_id": pa.array([], type=pa.string()), "sequence1": pa.array([], type=pa.string())}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({42: empty}))

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    f = out_dir / "SAMN_A.QM542.parquet"
    assert f.is_file()
    assert (f.stat().st_mode & 0o777) == 0o600
    assert duckdb.connect(":memory:").execute(f"SELECT count(*) FROM '{f}'").fetchone()[0] == 0
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.parquet",
        "masked-read-export.manifest.json",
        "notice.txt",
    ]


def test_mask_export_parquet_coalesces_row_groups(monkeypatch, tmp_path):
    """A multi-batch stream (the data plane sends ~2048-row DataChunks) must be
    coalesced into row groups sized by ROW_GROUP_SIZE_BYTES, not written one tiny
    row group per batch. Here the whole prep_sample is well under the byte cap, so the
    three input batches land in a single row group (guards the fragmentation
    regression a naive write_batch-per-batch would cause)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    batches = [
        pa.record_batch({"read_id": [f"r{b}{i}" for i in range(4)], "sequence1": ["ACGT"] * 4})
        for b in range(3)
    ]
    table = pa.Table.from_batches(batches)
    assert table.to_reader().read_all().num_rows == 12  # sanity: 3 batches kept
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({42: table}))

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    f = out_dir / "SAMN_A.QM542.parquet"
    md = pq.ParquetFile(f).metadata
    assert md.num_rows == 12
    assert md.num_row_groups == 1  # coalesced, not one row group per input batch


def test_mask_export_fastq_realigns_flight_buffers(monkeypatch, tmp_path):
    """The fastq path feeds Flight batches into DuckDB (the miint FORMAT FASTQ
    writer) → pyarrow.dataset → Acero. Flight zero-copies the gRPC body at an
    arbitrary base, so without realignment Acero logs a "poorly aligned input
    buffer" warning per column per batch (apache/arrow#37195). Regression guard:
    every fastq DoGet carries read_options with ensure_alignment=DataTypeSpecific."""
    import pyarrow as pa
    import pyarrow.ipc as ipc

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    tables = {
        42: pa.table(
            {
                "read_id": ["rA0"],
                "sequence1": ["ACGT"],
                "qual1": _qual([[40, 40, 40, 40]]),
                "sequence2": pa.array([None], type=pa.string()),
                "qual2": _qual([None]),
            }
        ),
        43: pa.table(
            {
                "read_id": ["rB0"],
                "sequence1": ["CCAA"],
                "qual1": _qual([[40, 40, 40, 40]]),
                "sequence2": pa.array([None], type=pa.string()),
                "qual2": _qual([None]),
            }
        ),
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "fastq",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0

    # One client, two DoGets (one per prep_sample), each carrying the realign option.
    assert len(fake_cls.instances) == 1
    options = fake_cls.instances[0].do_get_options
    assert len(options) == 2
    for opt in options:
        assert opt is not None, "fastq do_get called without FlightCallOptions"
        assert opt.read_options.ensure_alignment == ipc.Alignment.DataTypeSpecific


def _run_masked_export_capturing_options(monkeypatch, tmp_path, fmt, extra_argv):
    """Run `qiita mask export` over one prep_sample and return the captured
    FlightCallOptions of its single DoGet."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    tables = {
        42: pa.table(
            {
                "read_id": ["rA0"],
                "sequence1": ["ACGT"],
                "qual1": _qual([[40, 40, 40, 40]]),
                "sequence2": pa.array([None], type=pa.string()),
                "qual2": _qual([None]),
            }
        )
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
            *extra_argv,
        ]
    )
    assert rc == 0
    (options,) = fake_cls.instances[0].do_get_options
    return options


def test_mask_export_sends_no_compression_header_by_default(monkeypatch, tmp_path):
    """Default off: this CLI usually runs on the deploy host, which is above the
    break-even bandwidth. The request must stay indistinguishable from one made
    before the flag existed, so a pre-flag data plane still serves it."""
    from qiita_common.flight_constants import IPC_COMPRESSION_HEADER

    options = _run_masked_export_capturing_options(monkeypatch, tmp_path, "parquet", [])
    assert IPC_COMPRESSION_HEADER.encode() not in dict(options.headers)


def test_mask_export_compress_flag_requests_zstd(monkeypatch, tmp_path):
    from qiita_common.flight_constants import (
        IPC_COMPRESSION_HEADER,
        IPC_COMPRESSION_ZSTD,
    )

    options = _run_masked_export_capturing_options(monkeypatch, tmp_path, "parquet", ["--compress"])
    assert dict(options.headers)[IPC_COMPRESSION_HEADER.encode()] == (IPC_COMPRESSION_ZSTD.encode())


def test_mask_export_compress_keeps_the_fastq_realignment(monkeypatch, tmp_path):
    """The two knobs are independent and must not drop each other. Losing
    read_options here would silently reintroduce the Acero buffer-misalignment
    warnings that the realignment fix exists to suppress."""
    import pyarrow.ipc as ipc
    from qiita_common.flight_constants import IPC_COMPRESSION_HEADER

    options = _run_masked_export_capturing_options(monkeypatch, tmp_path, "fastq", ["--compress"])
    assert IPC_COMPRESSION_HEADER.encode() in dict(options.headers)
    assert options.read_options.ensure_alignment == ipc.Alignment.DataTypeSpecific


_NOT_PROCESSED = SampleResolutionState.NOT_PROCESSED


@pytest.mark.parametrize(
    ("accession", "state", "reason"),
    [
        (None, _NOT_PROCESSED, SampleResolutionReason.NO_USABLE_ACCESSION),
        ("../evil'", _NOT_PROCESSED, SampleResolutionReason.NO_USABLE_ACCESSION),
        ("SAMN\x1b[2J", _NOT_PROCESSED, SampleResolutionReason.NO_RUN),
        ("a/b", SampleResolutionState.INCOMPLETE, SampleResolutionReason.IN_PROGRESS),
    ],
)
def test_a_left_out_prep_sample_is_named_without_an_accession_that_cannot_name_a_file(
    monkeypatch, tmp_path, capsys, accession, state, reason
):
    """A left-out prep_sample is listed by its QL and QB, and by its accession only
    when that can name a file, whatever the reason it is left out. The others are
    exported, and the export exits 1 as for any left-out prep_sample."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {
                "prep_sample_idx": 43,
                "biosample_accession": accession,
                "resolution": _resolution(
                    43, state, 12 if state is SampleResolutionState.INCOMPLETE else None, reason
                ),
            },
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    fake_cls = _fake_flight_client_class(
        {42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"]})}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"

    assert cli.main(_export_argv(out_dir)) == 1
    err = capsys.readouterr().err
    assert f"QL643 (QB743): {state.value} ({reason.value})" in err
    if accession is not None:
        assert accession not in err
    assert (out_dir / "SAMN_A.QM542.parquet").is_file()


@pytest.mark.parametrize("accession", [None, "../evil", "a'b"])
def test_a_roster_listing_an_accession_that_cannot_name_a_file_is_refused(
    monkeypatch, tmp_path, capsys, accession
):
    """The roster's `samples` carry only accessions that can name a file; a reply that
    lists another fails validation, and nothing is minted for a ticket or written."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    served = _fake_masked_export_http(
        {"mask_idx": 3, "samples": [{"prep_sample_idx": 42, "biosample_accession": accession}]}
    )
    monkeypatch.setattr(_common.httpx, "request", served)
    out_dir = tmp_path / "exp"

    assert cli.main(_export_argv(out_dir)) == 1
    assert "biosample_accession" in capsys.readouterr().err
    assert served.tickets == []
    assert list(out_dir.iterdir()) == []


def _export_argv(out_dir, fmt="parquet", *extra):
    return [
        "mask",
        "export",
        *extra,
        "--run",
        "run-7",
        "--mask-idx",
        "3",
        "--format",
        fmt,
        "--output-dir",
        str(out_dir),
        "--data-plane-url",
        "grpc://dp:50051",
    ]


# The `decisions` block every fake roster carries unless a test sets its own.
ROSTER_DECISIONS = {
    "decision_set": "sha256:" + "3" * 64,
    "newest_event_at": None,
    "as_of": False,
    "as_of_scope": AS_OF_SCOPE,
    "equivalences_used": 0,
    "equivalences_used_set": "sha256:" + "4" * 64,
}


# A roster resolved across mask 3's group {3, 12}: 42 processed under 3, 43 under
# 12, 44 incomplete (a ticket under 12 still running), 45 not processed anywhere
# (and unsubmitted, which does not matter for a prep_sample that is not exported).
_GROUP_ROSTER = {
    "mask_idx": 3,
    "group": [3, 12],
    "samples": [
        {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
        {
            "prep_sample_idx": 43,
            "biosample_accession": "SAMN_B",
            "mask_state": None,
            "resolution": _resolution(43, SampleResolutionState.PROCESSED, 12),
        },
        {
            "prep_sample_idx": 44,
            "biosample_accession": "SAMN_C",
            "mask_state": None,
            "resolution": _resolution(
                44,
                SampleResolutionState.INCOMPLETE,
                12,
                SampleResolutionReason.IN_PROGRESS,
                ticket=99,
            ),
        },
        {
            "prep_sample_idx": 45,
            "biosample_accession": None,
            "mask_state": None,
            "resolution": _resolution(
                45, SampleResolutionState.NOT_PROCESSED, None, SampleResolutionReason.NO_RUN
            ),
        },
    ],
}


def _group_tables():
    import pyarrow as pa

    return {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }


def _ticket_masks(monkeypatch, served):
    """Wrap `served` to record the `(prep_sample_idx, mask_idx)` pair that each ticket
    POST's `QM` names."""
    from qiita_common.api_paths import URL_READ_MASKED_EXPORT_TICKET

    tickets: list[tuple[int, int]] = []

    def recording(method, url, **kw):
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            tickets.append(served.pairs[kw["json"]["export_id"]])
        return served(method, url, **kw)

    return tickets, recording


def test_mask_export_as_of_reaches_the_roster_and_each_ticket(monkeypatch, tmp_path):
    """--as-of-event is sent to the roster GET and on every ticket POST, and each
    manifest entry records the roster's decisions."""
    import json as _json

    from qiita_common.api_paths import URL_READ_MASKED_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    token = "sha256:" + "5" * 64
    decisions = {**ROSTER_DECISIONS, "decision_set": token, "as_of": True}
    served = _fake_masked_export_http({**_GROUP_ROSTER, "decisions": decisions})
    roster_params: list = []
    ticket_as_of: list = []

    def recording(method, url, **kw):
        if method == "GET":
            roster_params.append(kw.get("params"))
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            ticket_as_of.append(kw["json"].get("as_of_event"))
        return served(method, url, **kw)

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    monkeypatch.setattr(_common.httpx, "request", recording)
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))
    out_dir = tmp_path / "exp"
    argv = _export_argv(out_dir, "parquet", "--allow-partial", "--as-of-event", token)
    assert cli.main(argv) == 0

    assert roster_params == [{"mask_idx": 3, "instrument_run_id": "run-7", "as_of_event": token}]
    assert ticket_as_of == [token, token]
    files = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]
    assert {name: entry["decisions"] for name, entry in files.items()} == dict.fromkeys(
        files, decisions
    )


def test_mask_export_of_a_deprecated_mask_passes_the_flag_and_marks_the_read(
    monkeypatch, tmp_path, capsys
):
    """--include-deprecated reaches the roster GET; a roster marked deprecated sends
    the flag on every ticket, says so on stderr, and records it per file."""
    import json as _json

    from qiita_common.api_paths import URL_READ_MASKED_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "deprecated": True,
        "deprecation_reason": "kept host reads",
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    served = _fake_masked_export_http(roster)
    seen: dict[str, list] = {"params": [], "tickets": []}

    def recording(method, url, **kw):
        if method == "GET":
            seen["params"].append(kw.get("params"))
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            seen["tickets"].append(kw["json"])
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", recording)
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", "--include-deprecated")) == 0

    assert seen["params"] == [
        {"mask_idx": 3, "instrument_run_id": "run-7", "include_deprecated": "true"}
    ]
    assert seen["tickets"] == [{"export_id": "QM542", "include_deprecated": True}]
    entry = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]["SAMN_A.QM542.parquet"]
    assert entry["deprecated"] is True
    err = capsys.readouterr().err
    assert "mask 3 is deprecated (kept host reads)" in err
    assert "--include-deprecated" in err


def test_mask_export_exports_each_processed_prep_sample_from_its_mask(
    monkeypatch, tmp_path, capsys
):
    """Across a group: each processed prep_sample is exported under the mask that it
    resolved to, the rest are listed on stderr with their reason and skipped, the export
    exits 0 under --allow-partial, and the manifest names each file by public handles
    only."""
    import json as _json

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    tickets, recording = _ticket_masks(monkeypatch, _fake_masked_export_http(_GROUP_ROSTER))
    monkeypatch.setattr(_common.httpx, "request", recording)
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0

    assert tickets == [(42, 3), (43, 12)]
    assert fake_cls.instances[0].do_get_calls == [42, 43]
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.parquet",
        "SAMN_B.QM543.parquet",
        MANIFEST_NAME,
        _terms.NOTICE_FILENAME,
    ]
    text = (out_dir / MANIFEST_NAME).read_text()
    assert _json.loads(text) == {
        "files": {
            "SAMN_A.QM542.parquet": {
                "export_id": _sample_handle(42),
                "export_prep_sample_id": _prep_sample_handle(42),
                "biosample_accession": "SAMN_A",
                "export_processing_id": _mask_handle(3),
                "decisions": ROSTER_DECISIONS,
            },
            "SAMN_B.QM543.parquet": {
                "export_id": _sample_handle(43),
                "export_prep_sample_id": _prep_sample_handle(43),
                "biosample_accession": "SAMN_B",
                "export_processing_id": _mask_handle(12),
                "decisions": ROSTER_DECISIONS,
            },
        }
    }
    assert "_idx" not in text
    captured = capsys.readouterr()
    assert "exported 2 prep_sample(s)" in captured.out
    assert "not exported: 2 prep_sample(s)" in captured.err
    assert "QL644 (QB744, SAMN_C): incomplete (in_progress)" in captured.err
    assert "QL645 (QB745): not_processed (no_run)" in captured.err
    assert "work_ticket" not in captured.err


def test_mask_export_partial_without_the_flag_exits_1_and_keeps_its_files(
    monkeypatch, tmp_path, capsys
):
    """Without --allow-partial, a run that leaves prep_samples out exits 1; the files
    it wrote stay, recorded in the manifest."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import _read_export_manifest

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert sorted(_read_export_manifest(out_dir)) == [
        "SAMN_A.QM542.parquet",
        "SAMN_B.QM543.parquet",
    ]
    assert (out_dir / "SAMN_A.QM542.parquet").is_file()
    err = capsys.readouterr().err
    assert "2 prep_sample(s) were not exported" in err and "--allow-partial" in err


def test_mask_export_a_ticket_refused_partway_is_left_out(monkeypatch, tmp_path, capsys):
    """A 409 from the ticket route for one prep_sample (its resolution changed after the
    roster was read) lists it with the refusal and the export goes on to the next."""
    from qiita_common.api_paths import URL_READ_MASKED_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import _read_export_manifest

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {**_GROUP_ROSTER, "samples": _GROUP_ROSTER["samples"][:2]}
    served = _fake_masked_export_http(roster)
    resolution = _public_resolution(
        SampleResolutionState.INCOMPLETE, 12, SampleResolutionReason.IN_PROGRESS
    )

    def refusing(method, url, **kw):
        if (
            method == "POST"
            and url.endswith(URL_READ_MASKED_EXPORT_TICKET)
            and served.pairs[kw["json"]["export_id"]][0] == 42
        ):
            body = {
                "detail": {"reason": DefinitionGroupRefusal.INCOMPLETE, "resolution": resolution}
            }
            return httpx.Response(409, json=body, request=httpx.Request(method, url))
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", refusing)
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert fake_cls.instances[0].do_get_calls == [43]
    assert sorted(_read_export_manifest(out_dir)) == ["SAMN_B.QM543.parquet"]
    err = capsys.readouterr().err
    assert "QL642 (QB742, SAMN_A): incomplete (in_progress), mask 12" in err
    assert "refused: incomplete" in err
    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0


@pytest.mark.parametrize("extra", [(), ("--allow-partial",)])
def test_mask_export_with_nothing_processed_writes_nothing(monkeypatch, tmp_path, capsys, extra):
    """No processed prep_sample: no ticket is minted and nothing is streamed, the
    prep_samples are listed, and the export exits 1, with or without --allow-partial."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {**_GROUP_ROSTER, "samples": _GROUP_ROSTER["samples"][2:]}
    served = _fake_masked_export_http(roster)
    monkeypatch.setattr(_common.httpx, "request", served)
    fake_cls = _fake_flight_client_class({})
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", *extra)) == 1
    assert served.tickets == [] and fake_cls.instances == []
    assert list(out_dir.iterdir()) == []
    captured = capsys.readouterr()
    assert "exported 0 prep_sample(s)" in captured.err
    assert "QB744" in captured.err and "QB745" in captured.err


def test_mask_export_refused_roster_is_one_error(monkeypatch, tmp_path, capsys):
    """The roster route's 409 for a deprecated mask ends the export before anything
    is written."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")

    def refusing(method, url, **kw):
        return httpx.Response(
            409,
            json={"detail": "mask_definition 3 is deprecated"},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", refusing)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert "http error 409" in capsys.readouterr().err
    assert list(out_dir.iterdir()) == []


def test_mask_export_a_reply_without_decisions_is_one_error(monkeypatch, tmp_path, capsys):
    """A server reply with no `decisions` ends the export before anything is written,
    with an error that does not speak of a "roster"."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    served = _fake_masked_export_http({**_ONE_SAMPLE_ROSTER, "decisions": None})
    monkeypatch.setattr(_common.httpx, "request", served)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    err = capsys.readouterr().err
    assert "decisions" in err and "roster" not in err
    assert served.tickets == []


def _record(out_dir, name, export_processing_id):
    import json as _json

    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    (out_dir / MANIFEST_NAME).write_text(
        _json.dumps(
            {
                "files": {
                    name: {
                        "export_id": "QM1",
                        "biosample_accession": "SAMN_A",
                        "export_processing_id": export_processing_id,
                    }
                }
            }
        )
    )


@pytest.mark.parametrize(
    ("fmt", "name", "refusal"),
    [
        (
            "parquet",
            "SAMN_A.QM542.parquet",
            f"SAMN_A.QM542.parquet (recorded under QP5, now {_mask_handle(3)})",
        ),
        ("fastq", "SAMN_A.QM542.R1.fastq.gz", "refusing to overwrite 1 existing fastq file(s)"),
    ],
)
def test_mask_export_refuses_a_file_recorded_under_another_mask(
    monkeypatch, tmp_path, capsys, fmt, name, refusal
):
    """An existing file that the manifest records under another mask's handle is
    never replaced: the whole export is refused before any stream, and nothing
    changes."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    served = _fake_masked_export_http(_GROUP_ROSTER)
    monkeypatch.setattr(_common.httpx, "request", served)
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / name).write_bytes(b"from mask 5")
    _record(out_dir, name, "QP5")
    before = (out_dir / MANIFEST_NAME).read_text()

    assert cli.main(_export_argv(out_dir, fmt)) == 1

    err = capsys.readouterr().err
    assert refusal in err
    assert served.tickets == []
    assert fake_cls.instances == []
    assert (out_dir / name).read_bytes() == b"from mask 5"
    assert (out_dir / MANIFEST_NAME).read_text() == before
    assert sorted(p.name for p in out_dir.iterdir()) == [name, MANIFEST_NAME]


def test_mask_export_a_recorded_file_gone_from_disk_is_no_conflict(monkeypatch, tmp_path):
    """A manifest entry under another mask whose file no longer exists guards
    nothing: the prep_sample is exported and the entry rewritten."""
    import json as _json

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    _record(out_dir, "SAMN_A.QM542.parquet", "QP5")

    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0
    files = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]
    assert files["SAMN_A.QM542.parquet"]["export_processing_id"] == _mask_handle(3)


def test_mask_export_same_mask_keeps_the_count_rule(monkeypatch, tmp_path, capsys):
    """A file recorded under the same mask's handle follows the parquet count rule:
    unchanged counts skip it."""
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    tables = _group_tables()
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    pq.write_table(tables[42], out_dir / "SAMN_A.QM542.parquet")
    _record(out_dir, "SAMN_A.QM542.parquet", _mask_handle(3))

    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0
    assert fake_cls.instances[0].do_get_calls == [43]
    assert "exported 1 prep_sample(s) (skipped 1 already up to date)" in capsys.readouterr().out


_ONE_SAMPLE_ROSTER = {
    "mask_idx": 3,
    "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
}


def _patch_one_sample(monkeypatch):
    import pyarrow as pa

    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    served = _fake_masked_export_http(_ONE_SAMPLE_ROSTER)
    monkeypatch.setattr(_common.httpx, "request", served)
    fake_cls = _fake_flight_client_class(
        {42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]})}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    fake_cls.served = served
    return fake_cls


def test_mask_export_refuses_an_unrecorded_file(monkeypatch, tmp_path, capsys):
    """An export file that the manifest does not record refuses the export before any
    ticket is minted or anything streamed."""
    from qiita_control_plane.cli import user as cli

    name = "SAMN_A.QM542.parquet"
    fake_cls = _patch_one_sample(monkeypatch)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / name).write_bytes(b"old")
    (out_dir / "notes.txt").write_text("not an export file")

    assert cli.main(_export_argv(out_dir)) == 1
    err = capsys.readouterr().err
    assert (
        f"holds 1 export file(s) that masked-read-export.manifest.json does not record ({name})"
        in err
    )
    assert "--adopt-unrecorded" in err
    # Refused from the directory alone, before the roster read that would mint handles
    assert fake_cls.served.requests == []
    assert fake_cls.served.tickets == [] and fake_cls.instances == []
    assert sorted(p.name for p in out_dir.iterdir()) == [name, "notes.txt"]


def test_mask_export_adopt_rewrites_an_unrecorded_file_and_records_it(
    monkeypatch, tmp_path, capsys
):
    """Under --adopt-unrecorded an unrecorded file this export writes is rewritten from the
    data plane, never skipped as up to date, and recorded; the next export needs no flag."""
    import json as _json

    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    fake_cls = _patch_one_sample(monkeypatch)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    # Same count as the data plane's, so only adoption makes this a rewrite.
    pq.write_table(
        pa.table({"read_id": ["x", "y"], "sequence1": ["AAAA", "CCCC"]}),
        out_dir / "SAMN_A.QM542.parquet",
    )

    assert cli.main(_export_argv(out_dir, "parquet", "--adopt-unrecorded")) == 0
    assert fake_cls.instances[0].do_get_calls == [42]
    assert pq.read_table(out_dir / "SAMN_A.QM542.parquet").column("read_id").to_pylist() == [
        "rA0",
        "rA1",
    ]
    files = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]
    assert files == {
        "SAMN_A.QM542.parquet": {
            "export_id": _sample_handle(42),
            "export_prep_sample_id": _prep_sample_handle(42),
            "biosample_accession": "SAMN_A",
            "export_processing_id": _mask_handle(3),
            "decisions": ROSTER_DECISIONS,
        }
    }
    capsys.readouterr()

    assert cli.main(_export_argv(out_dir)) == 0
    assert "(skipped 1 already up to date)" in capsys.readouterr().out


@pytest.mark.parametrize("fmt", ["parquet", "fastq"])
def test_mask_export_ignores_a_file_of_the_earlier_naming(monkeypatch, tmp_path, fmt):
    """A file named <accession>.<run>.<pool>.<prep_sample>, the admin export's earlier
    naming, is not an export file: it does not refuse the export, is not replaced, and
    stays as it was."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import _read_export_manifest

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_ONE_SAMPLE_ROSTER))
    se = {
        "qual1": _qual([[40] * 4]),
        "sequence2": pa.array([None], type=pa.string()),
        "qual2": _qual([None]),
    }
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient",
        _fake_flight_client_class(
            {42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"], **se})}
        ),
    )
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    suffix = "parquet" if fmt == "parquet" else "fastq.gz"
    old = out_dir / f"SAMN_A.5.7.42.{suffix}"
    old.write_bytes(b"old")

    assert cli.main(_export_argv(out_dir, fmt)) == 0
    new = f"SAMN_A.QM542.{suffix}"
    assert old.read_bytes() == b"old"
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(
        [new, old.name, "masked-read-export.manifest.json", "notice.txt"]
    )
    assert sorted(_read_export_manifest(out_dir)) == [new]


def test_mask_export_adopted_file_of_a_refused_prep_sample_is_listed(monkeypatch, tmp_path, capsys):
    """Under --adopt-unrecorded, an unrecorded file of a prep_sample whose ticket is then
    refused (409) stays unrecorded and is listed as left in place."""
    from qiita_common.api_paths import URL_READ_MASKED_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    _patch_one_sample(monkeypatch)
    served = _fake_masked_export_http(_ONE_SAMPLE_ROSTER)

    def refusing(method, url, **kw):
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            body = {
                "detail": {
                    "reason": "QM542's masking under mask 3 was withdrawn as untrustworthy",
                    "mask_idx": 3,
                    "mask_state": MASK_SAMPLE_INVALIDATED,
                }
            }
            return httpx.Response(409, json=body, request=httpx.Request(method, url))
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", refusing)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / "SAMN_A.QM542.parquet").write_bytes(b"old")

    assert cli.main(_export_argv(out_dir, "parquet", "--adopt-unrecorded")) == 1
    err = capsys.readouterr().err
    assert "left 1 unrecorded export file(s) in place" in err and "SAMN_A.QM542.parquet" in err
    assert (
        "QL642 (QB742, SAMN_A): refused: QM542's masking under mask 3 was withdrawn"
        " as untrustworthy"
    ) in err
    assert "mask_sample" not in err


def test_mask_export_an_empty_or_new_directory_needs_no_flag(monkeypatch, tmp_path):
    from qiita_control_plane.cli import user as cli

    _patch_one_sample(monkeypatch)
    empty = tmp_path / "empty"
    empty.mkdir()
    assert cli.main(_export_argv(empty)) == 0
    assert cli.main(_export_argv(tmp_path / "new")) == 0


def test_mask_export_writes_the_notice_and_replaces_an_earlier_one(monkeypatch, tmp_path, capsys):
    """The notice for data users from `GET /api/v1/terms` lands beside the files, and an
    export into a directory an earlier export wrote replaces its notice, also when the
    prep_sample's parquet is found up to date."""
    from qiita_control_plane.cli import user as cli

    _patch_one_sample(monkeypatch)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 0
    notice = out_dir / _terms.NOTICE_FILENAME
    assert notice.read_text() == _terms.data_user_notice_text(FAKE_TERMS)
    capsys.readouterr()

    newer = FAKE_TERMS.model_copy(update={"version": "test-2"})
    monkeypatch.setattr(_terms, "fetch_terms", lambda base_url: newer)
    assert cli.main(_export_argv(out_dir)) == 0
    assert "exported 0 prep_sample(s) (skipped 1 already up to date)" in capsys.readouterr().out
    assert notice.read_text() == _terms.data_user_notice_text(newer)
    assert not any(p.name.endswith(".partial") for p in out_dir.iterdir())


def test_mask_export_whose_every_prep_sample_is_refused_writes_no_notice(monkeypatch, tmp_path):
    """The notice is written once a prep_sample's ticket is granted, so an export
    whose every ticket is refused (409) writes nothing, the notice included."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    fake_cls = _patch_one_sample(monkeypatch)

    def refusing(method, url, **kw):
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            body = {"detail": {"reason": "withdrawn", "mask_idx": 3}}
            return httpx.Response(409, json=body, request=httpx.Request(method, url))
        return fake_cls.served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", refusing)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 1
    assert list(out_dir.iterdir()) == []


def test_mask_export_a_failed_notice_write_writes_no_data_file(monkeypatch, tmp_path, capsys):
    """The notice is written before the first prep_sample's files, so a failed write
    exits 1 with no data file written and no partial left."""
    import os

    from qiita_control_plane.cli import user as cli

    _patch_one_sample(monkeypatch)
    real_replace = os.replace

    def failing_replace(src, dst):
        if Path(dst).name == _terms.NOTICE_FILENAME:
            raise OSError("disk full")
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", failing_replace)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert "disk full" in capsys.readouterr().err
    assert list(out_dir.iterdir()) == []


def test_two_concurrent_notice_writes_into_one_directory_both_succeed(monkeypatch, tmp_path):
    """Two exports writing the notice into one directory at once each write their
    own partial: both writes succeed, and the notice is one of the two texts,
    complete. Each write is held at its rename until the other reaches its own, so
    the two partials exist at the same time."""
    import os
    import threading
    from concurrent.futures import ThreadPoolExecutor

    real_replace = os.replace
    both_at_rename = threading.Barrier(2, timeout=10)

    def replace_together(src, dst):
        both_at_rename.wait()
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", replace_together)
    texts = ["first notice\n" * 1000, "second notice\n" * 1000]
    with ThreadPoolExecutor(max_workers=2) as pool:
        written = list(pool.map(lambda t: _terms.replace_notice_file(tmp_path, t), texts))
    assert written == [tmp_path / _terms.NOTICE_FILENAME] * 2
    assert (tmp_path / _terms.NOTICE_FILENAME).read_text() in texts
    assert [p.name for p in tmp_path.iterdir()] == [_terms.NOTICE_FILENAME]


def test_mask_export_stops_before_the_roster_when_the_terms_cannot_be_read(
    monkeypatch, tmp_path, capsys
):
    from qiita_control_plane.cli import user as cli

    fake_cls = _patch_one_sample(monkeypatch)

    def unreachable(base_url):
        raise httpx.ConnectError("refused", request=httpx.Request("GET", "https://qiita.test"))

    monkeypatch.setattr(_terms, "fetch_terms", unreachable)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert "could not reach" in capsys.readouterr().err
    assert fake_cls.served.requests == []
    assert list(out_dir.iterdir()) == []


def test_mask_export_manifest_keeps_entries_another_export_recorded(tmp_path):
    """Each record re-reads the manifest, so an entry that another export wrote after
    this one started is kept rather than overwritten by this export's copy."""
    import json as _json

    from qiita_control_plane.cli.user.mask_export import (
        MANIFEST_NAME,
        _read_export_manifest,
        _record_in_export_manifest,
    )

    entry = {"export_id": "QM1", "biosample_accession": "SAMN_A", "export_processing_id": "QP3"}
    _record_in_export_manifest(tmp_path, {"a.parquet": entry})
    assert _read_export_manifest(tmp_path) == {"a.parquet": entry}
    # Another export records b; this one, which read the manifest before, then records c.
    _record_in_export_manifest(tmp_path, {"b.parquet": entry})
    _record_in_export_manifest(tmp_path, {"c.parquet": entry})
    files = _json.loads((tmp_path / MANIFEST_NAME).read_text())["files"]
    assert sorted(files) == ["a.parquet", "b.parquet", "c.parquet"]
    assert sorted(p.name for p in tmp_path.iterdir()) == [MANIFEST_NAME]


def test_mask_export_manifest_waits_for_another_exports_lock(tmp_path):
    """A record waits while another export holds the directory's lock, then merges."""
    import fcntl
    import os
    import threading

    from qiita_control_plane.cli.user.mask_export import (
        _read_export_manifest,
        _record_in_export_manifest,
    )

    entry = {"export_id": "QM1", "biosample_accession": "SAMN_A", "export_processing_id": "QP3"}
    held = os.open(tmp_path, os.O_RDONLY)
    fcntl.flock(held, fcntl.LOCK_EX)
    try:
        writer = threading.Thread(
            target=_record_in_export_manifest, args=(tmp_path, {"a.parquet": entry})
        )
        writer.start()
        writer.join(timeout=0.5)
        assert writer.is_alive()
        assert _read_export_manifest(tmp_path) == {}
    finally:
        os.close(held)
    writer.join(timeout=10)
    assert not writer.is_alive()
    assert _read_export_manifest(tmp_path) == {"a.parquet": entry}


def test_mask_export_refuses_an_unreadable_manifest(monkeypatch, tmp_path, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / MANIFEST_NAME).write_text('{"files": [1]}')

    assert cli.main(_export_argv(out_dir)) == 1
    assert "is not a masked-read-export manifest" in capsys.readouterr().err
    assert fake_cls.instances == []


def test_mask_export_creates_missing_output_dir(monkeypatch, tmp_path):
    """The output directory (and any missing parents) is created on demand — it
    need not pre-exist."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient",
        _fake_flight_client_class({42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"]})}),
    )

    out_dir = tmp_path / "new" / "nested" / "exp"  # none of these exist yet
    assert not out_dir.exists()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    assert (out_dir / "SAMN_A.QM542.parquet").is_file()


def test_mask_export_skips_unchanged_parquet(monkeypatch, tmp_path, capsys):
    """Re-exporting when nothing changed skips every prep_sample: the second export probes
    the data plane's count (count_doget), finds it equals the on-disk record
    count, and neither re-streams (no DoGet) nor rewrites the file."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    tables = {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    argv = [
        "mask",
        "export",
        "--run",
        "run-7",
        "--mask-idx",
        "3",
        "--format",
        "parquet",
        "--output-dir",
        str(out_dir),
        "--data-plane-url",
        "grpc://dp:50051",
    ]
    assert cli.main(argv) == 0  # first export writes both files
    assert fake_cls.instances[0].do_get_calls == [42, 43]
    capsys.readouterr()  # discard first-run output

    assert cli.main(argv) == 0  # second export: nothing changed
    assert "exported 0 prep_sample(s) (skipped 2 already up to date)" in capsys.readouterr().out
    # The second export streamed nothing (every prep_sample skipped) but counted both.
    rerun = fake_cls.instances[-1]
    assert rerun.do_get_calls == []
    assert sorted(rerun.do_action_calls) == [42, 43]


def test_mask_export_overwrites_changed_parquet(monkeypatch, tmp_path):
    """When the data plane's count differs from the on-disk file (reads added or
    removed since the last export), the prep_sample is re-streamed and overwritten."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    # A stale on-disk export with 1 row; the data plane now reports 2.
    pq.write_table(
        pa.table({"read_id": ["old"], "sequence1": ["AAAA"]}),
        out_dir / "SAMN_A.QM542.parquet",
    )
    _record(out_dir, "SAMN_A.QM542.parquet", _mask_handle(3))
    fake_cls = _fake_flight_client_class(  # count_doget defaults to the table's 2 rows
        {42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]})}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    # On-disk (1) != remote (2) → counted, then re-streamed and overwritten.
    assert fake_cls.instances[-1].do_action_calls == [42]
    assert fake_cls.instances[-1].do_get_calls == [42]
    assert pq.ParquetFile(out_dir / "SAMN_A.QM542.parquet").metadata.num_rows == 2


# The roster GET runs before the loop over prep_samples and the ticket POST
# inside it; each sits under its own except arms.
@pytest.mark.parametrize("unreachable_method", ["GET", "POST"])
def test_mask_export_unreachable_control_plane_is_one_line(
    monkeypatch, tmp_path, capsys, unreachable_method
):
    """A connection failure (no HTTP response at all) is one stderr line naming
    the URL it tried, and exit 1, not a traceback, whichever request hits it.
    `--retry-seconds 0` so the ticket POST's failure is reported on its first
    attempt rather than after the retry window."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    serve = _fake_masked_export_http(roster)

    def fake_request(method, url, **kwargs):
        if method == unreachable_method:
            raise httpx.ConnectError("Connection refused", request=httpx.Request(method, url))
        return serve(method, url, **kwargs)

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    fake_cls = _fake_flight_client_class({42: pa.table({"read_id": ["r"], "sequence1": ["A"]})})
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "--base-url",
            "http://localhost:9999",
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
            "--retry-seconds",
            "0",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert "could not reach http://localhost:9999" in err
    assert list(out_dir.iterdir()) == []


# ---------------------------------------------------------------------------
# mask export (fastq path — R1/R2)
#
# These run the REAL miint FORMAT FASTQ writer (miint is a core dependency,
# installed/loaded by setup_miint_test_env in tests/conftest.py). The fake
# Flight stream hands DuckDB a table carrying the read_masked macro's columns
# (read_id, sequence1, qual1, sequence2, qual2; qual* are UTINYINT[]); pairing
# is read from sequence2 null-ness, since the roster carries no paired flag.
# ---------------------------------------------------------------------------


def _qual(rows):
    """A UTINYINT[]-typed Arrow column (list<uint8>) — what read_fastx emits and
    the FASTQ writer encodes back as ASCII phred+33."""
    import pyarrow as pa

    return pa.array(rows, type=pa.list_(pa.uint8()))


def _read_gz_text(path):
    """Decompress a gzip-compressed fastq output to text (fastq is written
    `<stem>.fastq.gz` via the FORMAT FASTQ writer's COMPRESSION 'gzip')."""
    import gzip

    with gzip.open(path, "rt") as fh:
        return fh.read()


def _run_masked_export(
    monkeypatch, tmp_path, table, *, fmt="fastq", data_plane_url="grpc://dp:50051"
):
    """Drive a single-prep_sample export against the fake roster, returning
    (rc, out_dir). A fake Flight stream serves `table`; with `table=None` none is
    installed, so pyarrow builds a real client from `data_plane_url`."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    if table is not None:
        monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({42: table}))

    out_dir = tmp_path / "exp"
    out_dir.mkdir(exist_ok=True)
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            data_plane_url,
        ]
    )
    return rc, out_dir


def test_mask_export_single_end_fastq(monkeypatch, tmp_path):
    """A single-end prep_sample (sequence2 NULL throughout) → one gzip <stem>.fastq.gz,
    0600, no R1/R2 split. UTINYINT[] qual written ASCII phred+33 (Q40 → 'I')."""
    import pyarrow as pa

    table = pa.table(
        {
            "read_id": pa.array(["rS0", "rS1"]),
            "sequence1": pa.array(["GGGGCCCC", "AAAACCCC"]),
            "qual1": _qual([[40] * 8, [40] * 8]),
            "sequence2": pa.array([None, None], type=pa.string()),
            "qual2": _qual([None, None]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 0

    f = out_dir / "SAMN_A.QM542.fastq.gz"
    assert f.is_file()
    assert (f.stat().st_mode & 0o777) == 0o600
    lines = _read_gz_text(f).splitlines()
    assert lines[:4] == ["@rS0", "GGGGCCCC", "+", "IIIIIIII"]
    assert len(lines) == 8  # two single-end records, 4 lines each
    # No paired split, no leftover .partial.
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.fastq.gz",
        "masked-read-export.manifest.json",
        "notice.txt",
    ]


def test_mask_export_paired_fastq_r1_r2(monkeypatch, tmp_path):
    """A paired prep_sample (sequence2 set) → <stem>.R1.fastq.gz + <stem>.R2.fastq.gz via
    the {ORIENTATION} placeholder, each 0600, no single-file <stem>.fastq.gz. Mates
    split sequence1→R1 / sequence2→R2; qual phred+33 (Q30..37 → '?@ABCDEF')."""
    import pyarrow as pa

    table = pa.table(
        {
            "read_id": pa.array(["readP1", "readP2"]),
            "sequence1": pa.array(["ACGTACGT", "AAAACCCC"]),
            "qual1": _qual([[30, 31, 32, 33, 34, 35, 36, 37], [38] * 8]),
            "sequence2": pa.array(["TTGGCCAA", "GGGGTTTT"]),
            "qual2": _qual([[20, 21, 22, 23, 24, 25, 26, 27], [28] * 8]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 0

    r1 = out_dir / "SAMN_A.QM542.R1.fastq.gz"
    r2 = out_dir / "SAMN_A.QM542.R2.fastq.gz"
    assert r1.is_file() and r2.is_file()
    assert (r1.stat().st_mode & 0o777) == 0o600
    assert (r2.stat().st_mode & 0o777) == 0o600
    assert _read_gz_text(r1).splitlines()[:4] == ["@readP1", "ACGTACGT", "+", "?@ABCDEF"]
    assert _read_gz_text(r2).splitlines()[:4] == ["@readP1", "TTGGCCAA", "+", "56789:;<"]
    assert len(_read_gz_text(r1).splitlines()) == 8  # two records per mate
    assert len(_read_gz_text(r2).splitlines()) == 8
    # Split output only — no single-file form, no leftover .partial.
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.R1.fastq.gz",
        "SAMN_A.QM542.R2.fastq.gz",
        "masked-read-export.manifest.json",
        "notice.txt",
    ]


def test_mask_export_paired_fastq_streams_all_batches(monkeypatch, tmp_path):
    """Pairing is decided by peeking the FIRST batch; the rest of the stream must
    still reach the COPY. A 2-batch paired stream → both reads land in R1/R2,
    guarding against the peeked prefix being dropped (not chained back)."""
    import pyarrow as pa

    b1 = pa.record_batch(
        {
            "read_id": pa.array(["p1"]),
            "sequence1": pa.array(["ACGTACGT"]),
            "qual1": _qual([[40] * 8]),
            "sequence2": pa.array(["TTGGCCAA"]),
            "qual2": _qual([[40] * 8]),
        }
    )
    b2 = pa.record_batch(
        {
            "read_id": pa.array(["p2"]),
            "sequence1": pa.array(["AAAACCCC"]),
            "qual1": _qual([[40] * 8]),
            "sequence2": pa.array(["GGGGTTTT"]),
            "qual2": _qual([[40] * 8]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, pa.Table.from_batches([b1, b2]))
    assert rc == 0

    r1 = _read_gz_text(out_dir / "SAMN_A.QM542.R1.fastq.gz").splitlines()
    r2 = _read_gz_text(out_dir / "SAMN_A.QM542.R2.fastq.gz").splitlines()
    assert "@p1" in r1 and "@p2" in r1  # both reads, not only the peeked first batch
    assert "@p1" in r2 and "@p2" in r2


def test_mask_export_empty_prep_sample_fastq(monkeypatch, tmp_path):
    """A prep_sample with zero masked reads → one empty <stem>.fastq.gz, no R1/R2 split.
    `bool_or(...)` over zero rows is SQL NULL, so pairing detection must treat an
    empty prep_sample as single-end (not crash, not split)."""
    import pyarrow as pa

    table = pa.table(
        {
            "read_id": pa.array([], type=pa.string()),
            "sequence1": pa.array([], type=pa.string()),
            "qual1": _qual([]),
            "sequence2": pa.array([], type=pa.string()),
            "qual2": _qual([]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 0

    f = out_dir / "SAMN_A.QM542.fastq.gz"
    assert f.is_file()
    assert (f.stat().st_mode & 0o777) == 0o600
    assert _read_gz_text(f) == ""  # zero records
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.fastq.gz",
        "masked-read-export.manifest.json",
        "notice.txt",
    ]


# Any one of the names a prep_sample's export could commit blocks the export: the
# single-end file, or either half of a prior paired export.
@pytest.mark.parametrize("suffix", ["fastq.gz", "R1.fastq.gz", "R2.fastq.gz"])
def test_mask_export_fastq_refuses_existing_file(monkeypatch, tmp_path, capsys, suffix):
    """fastq export never overwrites: if any target filename already exists, the
    command fails up front (exit 1) before constructing a Flight client or
    streaming — no count probe, no DoGet, and the existing file is left intact."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    se = {
        "qual1": _qual([[40] * 4]),
        "sequence2": pa.array([None], type=pa.string()),
        "qual2": _qual([None]),
    }
    fake_cls = _fake_flight_client_class(
        {
            42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"], **se}),
            43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"], **se}),
        }
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    preexisting = out_dir / f"SAMN_B.QM543.{suffix}"
    preexisting.write_bytes(b"stale")
    _record(out_dir, preexisting.name, _mask_handle(3))

    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            "fastq",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert "refusing to overwrite" in err
    assert preexisting.name in err
    # Failed before any Flight work; the stale file is the only thing on disk.
    assert fake_cls.instances == []
    assert preexisting.read_bytes() == b"stale"
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(
        [preexisting.name, "masked-read-export.manifest.json"]
    )


# A refused DoGet and a stream cut after its first batch reach different except
# arms in `_handle_mask_export`; the comment on the later arm says why.
@pytest.mark.parametrize(
    ("fmt", "failure", "prefix", "message"),
    [
        ("parquet", "refused", "flight error: ", "data plane unavailable"),
        ("parquet", "midstream", "error: ", "data plane stream cut"),
        ("fastq", "midstream", "error: Invalid Input Error: ", "data plane stream cut"),
    ],
)
def test_mask_export_data_plane_failure_is_an_error_not_a_traceback(
    monkeypatch, tmp_path, capsys, fmt, failure, prefix, message
):
    """A data plane failure, whether it refuses the DoGet or cuts the stream after
    its first batch, is a stderr message and exit 1, and the prep_sample being
    written leaves no partial file behind; the notice, written once its ticket was
    granted, stays."""
    import pyarrow as pa
    import pyarrow.flight as flight

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    table = pa.table(
        {
            "read_id": pa.array(["rS0"]),
            "sequence1": pa.array(["GGGGCCCC"]),
            "qual1": _qual([[40] * 8]),
            "sequence2": pa.array([None], type=pa.string()),
            "qual2": _qual([None]),
        }
    )

    def batches():
        yield from table.to_batches()
        raise OSError("data plane stream cut")

    def do_get(self, ticket, options=None):
        if failure == "refused":
            raise flight.FlightUnavailableError("data plane unavailable")
        return DoGetStream(pa.RecordBatchReader.from_batches(table.schema, batches()))

    fake_cls = _fake_flight_client_class({42: table})
    monkeypatch.setattr(fake_cls, "do_get", do_get)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.startswith(prefix), err
    assert message in err
    assert [p.name for p in out_dir.iterdir()] == [_terms.NOTICE_FILENAME]


def test_mask_export_miint_load_failure_is_an_error_not_a_traceback(monkeypatch, tmp_path, capsys):
    """A fastq export on a client where miint cannot be installed or loaded is a
    stderr message and exit 1, before any prep_sample is streamed."""
    import duckdb
    import pyarrow as pa

    from qiita_control_plane.cli.user import mask_export

    def no_miint():
        raise duckdb.IOException("Failed to download extension miint")

    monkeypatch.setattr(mask_export, "connect_with_miint", no_miint)
    table = pa.table({"read_id": ["rS0"], "sequence1": ["GGGG"]})
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 1
    err = capsys.readouterr().err
    assert err.startswith("error: "), err
    assert "Failed to download extension miint" in err
    assert list(out_dir.iterdir()) == []


@pytest.mark.parametrize(
    ("data_plane_url", "message"),
    [
        ("not a uri", "Cannot parse URI"),
        # Parses, but Flight has no transport for the scheme (ArrowKeyError).
        ("http://dp:50051", "No client transport implementation for http"),
    ],
)
def test_mask_export_refused_data_plane_url_is_an_error(
    monkeypatch, tmp_path, capsys, data_plane_url, message
):
    """pyarrow refuses the URL when the client is built; that is a stderr
    message and exit 1, not a traceback."""
    rc, out_dir = _run_masked_export(
        monkeypatch, tmp_path, None, fmt="parquet", data_plane_url=data_plane_url
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.startswith("error: "), err
    assert message in err
    assert list(out_dir.iterdir()) == []


def test_mask_export_unreadable_parquet_target_is_an_error(monkeypatch, tmp_path, capsys):
    """An existing parquet target that is not parquet cannot be counted for the
    re-export check; that is a stderr message and exit 1, and the file is left
    as it was."""
    import pyarrow as pa

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    target = out_dir / "SAMN_A.QM542.parquet"
    target.write_bytes(b"not parquet")
    table = pa.table({"read_id": ["r"], "sequence1": ["A"]})
    rc, _ = _run_masked_export(monkeypatch, tmp_path, table, fmt="parquet")
    assert rc == 1
    assert capsys.readouterr().err.startswith("error: ")
    assert target.read_bytes() == b"not parquet"


def test_mask_export_bug_is_a_traceback(monkeypatch, tmp_path):
    """A plain ValueError from this code is a bug, not a failure of the data
    plane or the client host, so the handler lets it propagate."""
    import pyarrow as pa

    from qiita_control_plane.cli.user import mask_export

    def bug(*args, **kwargs):
        raise ValueError("a bug in the writer")

    monkeypatch.setattr(mask_export, "_write_masked_sample", bug)
    table = pa.table({"read_id": ["r"], "sequence1": ["A"]})
    with pytest.raises(ValueError, match="a bug in the writer"):
        _run_masked_export(monkeypatch, tmp_path, table, fmt="parquet")


def test_export_stem_is_the_accession_and_the_export_id():
    """Pins the stem's exact shape: the biosample accession and the prep_sample's public
    handle, nothing else."""
    from qiita_control_plane.cli.user.mask_export import _export_stem

    assert _export_stem("SAMN_A", "QM542") == "SAMN_A.QM542"


@pytest.mark.parametrize(
    ("name", "export"),
    [
        ("SAMN_A.QM542.parquet", True),
        ("SAMN_A.QM542.R1.fastq.gz", True),
        ("SAMN_A.5.7.42.parquet", False),
        ("SAMN_A.5.7.42.R2.fastq.gz", False),
        ("SAMN_A.QM542.parquet.partial", False),
        ("notes.txt", False),
        ("SAMN_A.5.7.parquet", False),
    ],
)
def test_export_file_name_patterns(name, export):
    """Only the current naming is an export file; the earlier
    `<accession>.<run>.<pool>.<prep_sample>` naming is not recognized."""
    from qiita_control_plane.cli.user.mask_export import _EXPORT_NAME

    assert bool(_EXPORT_NAME.match(name)) is export


@pytest.mark.parametrize("fmt", ["parquet", "fastq"])
def test_mask_export_leaves_no_file_when_the_stream_is_short(monkeypatch, tmp_path, capsys, fmt):
    """The data plane counts one row more than prep_sample 42's stream delivers. The
    count check runs before the partials are renamed, so no file of that prep_sample is
    left under any name, and the command reports it and exits 1."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    roster = {
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster))
    tables = {
        42: pa.table(
            {
                "sequence_idx": pa.array([1, 2], pa.int64()),
                "read_id": ["rA0", "rA1"],
                "sequence1": ["ACGT", "TTGG"],
                "qual1": pa.array([[30] * 4, [30] * 4], pa.list_(pa.uint8())),
                "sequence2": pa.array([None, None], pa.string()),
                "qual2": pa.array([None, None], pa.list_(pa.uint8())),
            }
        )
    }
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient", _fake_flight_client_class(tables, counts_by_prep={42: 3})
    )
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "mask",
            "export",
            "--run",
            "run-7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    assert "delivered 2 rows, but the data plane sent 3" in capsys.readouterr().err
    assert [p.name for p in out_dir.iterdir() if "SAMN_A" in p.name] == []


# ---------------------------------------------------------------------------
# Naming the prep_samples, and the fields that the user's roster adds
# ---------------------------------------------------------------------------


def _patch_roster_params(monkeypatch, roster=_ONE_SAMPLE_ROSTER):
    """Serve `roster`, and return the list each roster GET's params are appended to."""
    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    served = _fake_masked_export_http(roster)
    params: list = []

    def recording(method, url, **kw):
        if method == "GET":
            params.append(kw.get("params"))
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", recording)
    return params, served


def _names_argv(out_dir, *names):
    return [
        "mask",
        "export",
        *names,
        "--mask-idx",
        "3",
        "--format",
        "parquet",
        "--output-dir",
        str(out_dir),
        "--data-plane-url",
        "grpc://dp:50051",
    ]


def test_mask_export_sends_each_name_to_the_roster(monkeypatch, tmp_path):
    """A study's QS, each biosample's QB (repeatable) and a run's id reach the roster
    as given; the roster combines them."""
    import pyarrow as pa

    from qiita_control_plane.cli import user as cli

    params, _ = _patch_roster_params(monkeypatch)
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient",
        _fake_flight_client_class({42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"]})}),
    )
    argv = _names_argv(
        tmp_path / "exp",
        "--study",
        "QS11",
        "--biosample",
        "QB1",
        "--biosample",
        "QB2",
        "--run",
        "run-7",
    )

    assert cli.main(argv) == 0
    assert params == [
        {
            "mask_idx": 3,
            "study": "QS11",
            "biosample": ["QB1", "QB2"],
            "instrument_run_id": "run-7",
        }
    ]


def test_mask_export_needs_a_name(tmp_path, capsys):
    from qiita_control_plane.cli import user as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(_names_argv(tmp_path / "exp"))
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "--study" in err and "--biosample" in err and "--run" in err


def test_mask_export_takes_no_pool_idx(tmp_path, capsys):
    """A pool is named by its run: the internal `--sequenced-pool-idx` is gone."""
    from qiita_control_plane.cli import user as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(_names_argv(tmp_path / "exp", "--run", "run-7", "--sequenced-pool-idx", "7"))
    assert exc.value.code == 2
    assert "unrecognized arguments: --sequenced-pool-idx" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("flag", "value"),
    [("--study", "QB1"), ("--study", "12"), ("--biosample", "QS1"), ("--biosample", "QB")],
)
def test_mask_export_refuses_a_malformed_handle(tmp_path, capsys, flag, value):
    from qiita_control_plane.cli import user as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(_names_argv(tmp_path / "exp", flag, value))
    assert exc.value.code == 2
    assert value in capsys.readouterr().err


@pytest.mark.parametrize(("flag", "name"), [("--study", "QS9"), ("--run", "RUN9")])
def test_mask_export_a_missing_name_fails_before_any_ticket(
    monkeypatch, tmp_path, capsys, flag, name
):
    """A name the roster reports missing (unknown, one the caller cannot read, or a run
    with nothing they may read but retired or ENA-flagged prep_samples; the roster does
    not say which) ends the export with exit 1, naming it and saying what a missing name
    covers, before any ticket is minted or anything streamed."""
    from qiita_control_plane.cli import user as cli

    _, served = _patch_roster_params(
        monkeypatch, {**_ONE_SAMPLE_ROSTER, "samples": [], "missing": [name]}
    )
    fake_cls = _fake_flight_client_class({})
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"

    assert cli.main(_names_argv(out_dir, flag, name)) == 1
    err = " ".join(capsys.readouterr().err.split())
    assert f"not found: {name}." in err
    assert "A name that you may not read" in err
    assert (
        "a run with no prep_sample that you may read other than retired or ENA-flagged ones" in err
    )
    assert served.tickets == [] and fake_cls.instances == []
    assert not out_dir.exists() or list(out_dir.iterdir()) == []


def test_mask_export_a_stale_token_is_told_to_log_in_again(monkeypatch, tmp_path, capsys):
    """A token minted before the role carried read_masked:export is refused at its
    first ticket; the export says to log in again and leaves no file."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import user as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_user")
    served = _fake_masked_export_http(_ONE_SAMPLE_ROSTER)

    def stale(method, url, **kw):
        if method == "POST" and url.endswith(URL_READ_MASKED_EXPORT_TICKET):
            return httpx.Response(
                403,
                json={"detail": "token lacks scope read_masked:export"},
                headers={STALE_TOKEN_SCOPE_HEADER: "1"},
                request=httpx.Request(method, url),
            )
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", stale)
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({}))
    out_dir = tmp_path / "exp"

    assert cli.main(_export_argv(out_dir)) == 1
    assert "qiita login" in capsys.readouterr().err
    assert list(out_dir.iterdir()) == []
