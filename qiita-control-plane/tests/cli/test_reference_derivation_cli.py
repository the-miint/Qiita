"""Unit tests for `qiita reference derivation`, `qiita reference derive-host` and
`qiita reference derive-genome-subset` (no DB, no server)."""

import json
import logging

import httpx
import pytest
from qiita_common.api_paths import (
    URL_REFERENCE_DERIVATION,
    URL_REFERENCE_DERIVE,
    URL_REFERENCE_DERIVE_GENOME_SUBSET,
    URL_REFERENCE_INDEX,
    URL_WORK_TICKET_BY_IDX,
    URL_WORK_TICKET_PREFIX,
)
from qiita_common.models import (
    GENOME_SUBSET,
    HOST_CONTIG_EXCLUSION,
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    ReferenceIndexState,
    ScopeTargetKind,
    WorkTicketState,
)

from .conftest import fake_reference

SOURCE = 4
DERIVED = 9
TICKET = 77


def test_derivation_gets_the_route(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _reference_derivation as rd

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured.update(method=method, url=url)
        return httpx.Response(200, json={"excluded": []}, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    assert rd._derivation_via_route("http://cp", "qk", 9) == {"excluded": []}
    assert captured == {
        "method": "GET",
        "url": f"http://cp{URL_REFERENCE_DERIVATION.format(reference_idx=9)}",
    }


def test_user_parser_wires_derivation():
    from qiita_control_plane.cli import _reference_derivation as rd
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(
        ["reference", "derivation", "--reference", *fake_reference(9)]
    )
    assert args.handler is rd._handle_derivation
    assert args.reference == fake_reference(9)


# =============================================================================
# derive-host
# =============================================================================


def _index_row(idx, index_type, params, *, shard_id=None):
    return {
        "reference_index_idx": idx,
        "reference_idx": SOURCE,
        "index_type": index_type,
        "fs_path": f"/derived/{index_type}",
        "params": params,
        "created_at": "2026-12-01T00:00:00Z",
        "shard_id": shard_id,
        "state": ReferenceIndexState.ACTIVE,
    }


_RYPE = _index_row(2, HOST_FILTER_INDEX_TYPE_RYPE, {"k": 64, "w": 25, "bucket_name": "host"})
_MINIMAP2 = _index_row(
    1, HOST_FILTER_INDEX_TYPE_MINIMAP2, {"preset": "map-hifi", "num_subjects": 3}
)


def _transport(indexes, *, submit_status=202):
    calls: list[tuple[str, str, dict | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        path = request.url.path
        if path == URL_REFERENCE_INDEX.format(reference_idx=SOURCE):
            return httpx.Response(200, json=indexes)
        if path == URL_REFERENCE_DERIVE.format(reference_idx=SOURCE):
            return httpx.Response(
                201,
                json={
                    "reference_idx": DERIVED,
                    "source_reference_idx": SOURCE,
                    "method": HOST_CONTIG_EXCLUSION,
                    "excluded": [],
                },
            )
        if path == URL_REFERENCE_DERIVE_GENOME_SUBSET.format(reference_idx=SOURCE):
            return httpx.Response(
                201,
                json={
                    "reference_idx": DERIVED,
                    "source_reference_idx": SOURCE,
                    "method": GENOME_SUBSET,
                    "excluded": [],
                    "kept_genome_count": len(body["genome_source_ids"]),
                },
            )
        if path == URL_WORK_TICKET_PREFIX:
            return httpx.Response(submit_status, json={"work_ticket_idx": TICKET})
        if path == URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=TICKET):
            return httpx.Response(
                200, json={"work_ticket_idx": TICKET, "state": WorkTicketState.COMPLETED}
            )
        return httpx.Response(404, text=f"unhandled: {request.method} {path}")

    return httpx.MockTransport(handler), calls


async def _derive(indexes, *, submit_status=202, **kwargs):
    from qiita_control_plane.cli._reference_derivation import do_host_reference_derive

    transport, calls = _transport(indexes, submit_status=submit_status)
    async with httpx.AsyncClient(transport=transport, base_url="http://cp.test") as http:
        result = await do_host_reference_derive(
            http=http,
            token="t",
            source_reference_idx=SOURCE,
            name="human",
            version="1.1",
            poll_interval_seconds=0,
            **kwargs,
        )
    return result, calls


def _submitted(calls) -> dict:
    return next(b for m, p, b in calls if m == "POST" and p == URL_WORK_TICKET_PREFIX)


async def test_derive_host_rebuilds_the_sources_indexes_with_its_settings():
    from qiita_control_plane.cli._reference_derivation import (
        HOST_REFERENCE_DERIVE_ACTION_ID,
        HOST_REFERENCE_DERIVE_ACTION_VERSION,
    )

    result, calls = await _derive([_RYPE, _MINIMAP2])

    assert [(m, p) for m, p, _ in calls] == [
        ("GET", URL_REFERENCE_INDEX.format(reference_idx=SOURCE)),
        ("POST", URL_REFERENCE_DERIVE.format(reference_idx=SOURCE)),
        ("POST", URL_WORK_TICKET_PREFIX),
        ("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=TICKET)),
    ]
    assert calls[1][2] == {"name": "human", "version": "1.1"}
    assert _submitted(calls) == {
        "action_id": HOST_REFERENCE_DERIVE_ACTION_ID,
        "action_version": HOST_REFERENCE_DERIVE_ACTION_VERSION,
        "scope_target": {"kind": ScopeTargetKind.REFERENCE, "reference_idx": DERIVED},
        "action_context": {
            "source_reference_idx": SOURCE,
            "build_rype": True,
            "build_minimap2": True,
            "rype_w": 25,
            "minimap2_preset": "map-hifi",
        },
    }
    assert result["reference_idx"] == DERIVED
    assert result["work_ticket_idx"] == TICKET
    assert result["work_ticket"]["state"] == WorkTicketState.COMPLETED


async def test_derive_host_builds_only_the_index_types_the_source_has():
    _, calls = await _derive([_RYPE], watch=False)
    assert _submitted(calls)["action_context"] == {
        "source_reference_idx": SOURCE,
        "build_rype": True,
        "build_minimap2": False,
        "rype_w": 25,
    }


async def test_derive_host_skips_an_index_type_opted_out_of():
    _, calls = await _derive([_RYPE, _MINIMAP2], build_minimap2=False, watch=False)
    assert _submitted(calls)["action_context"] == {
        "source_reference_idx": SOURCE,
        "build_rype": True,
        "build_minimap2": False,
        "rype_w": 25,
    }


async def test_derive_host_reads_each_types_newest_whole_reference_index():
    """GET /reference/{idx}/index lists newest first; a shard row is not the host
    index the derived one rebuilds."""
    rows = [
        _index_row(5, HOST_FILTER_INDEX_TYPE_RYPE, {"w": 40}, shard_id=0),
        _index_row(3, HOST_FILTER_INDEX_TYPE_RYPE, {"w": 30}),
        _RYPE,
        _MINIMAP2,
    ]
    _, calls = await _derive(rows, watch=False)
    context = _submitted(calls)["action_context"]
    assert (context["rype_w"], context["minimap2_preset"]) == (30, "map-hifi")


async def test_derive_host_flag_overrides_the_sources_setting():
    _, calls = await _derive([_RYPE, _MINIMAP2], rype_w=31, minimap2_preset="sr", watch=False)
    context = _submitted(calls)["action_context"]
    assert (context["rype_w"], context["minimap2_preset"]) == (31, "sr")


@pytest.mark.parametrize(
    ("indexes", "kwargs", "match"),
    [
        pytest.param([], {}, "has no host index", id="source-has-none"),
        pytest.param([_RYPE], {"build_rype": False}, "would build no index", id="opted-out"),
        pytest.param([_RYPE], {"minimap2_preset": "sr"}, "--minimap2-preset", id="unbuilt-mm2"),
        pytest.param(
            [_RYPE, _MINIMAP2], {"build_rype": False, "rype_w": 30}, "--rype-w", id="unbuilt-rype"
        ),
        pytest.param(
            [_index_row(3, HOST_FILTER_INDEX_TYPE_RYPE, {"k": 64})],
            {},
            "records no 'w'",
            id="source-setting-missing",
        ),
    ],
)
async def test_derive_host_refuses_before_creating_anything(indexes, kwargs, match):
    with pytest.raises(ValueError, match=match):
        await _derive(indexes, **kwargs)


async def test_derive_host_names_the_reference_a_failed_submit_leaves(caplog):
    with caplog.at_level(logging.ERROR), pytest.raises(httpx.HTTPStatusError):
        await _derive([_RYPE], submit_status=422)
    assert f"reference {DERIVED}" in caplog.text
    assert '"source_reference_idx": 4' in caplog.text


def test_user_parser_wires_derive_host():
    from qiita_control_plane.cli import _reference_derivation as rd
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(
        [
            "reference",
            "derive-host",
            "--source-reference",
            *fake_reference(4),
            "--name",
            "human",
            "--version",
            "1.1",
            "--no-minimap2-index",
            "--rype-w",
            "30",
        ]
    )
    assert args.handler is rd._handle_derive_host
    assert (args.source_reference, args.name, args.version) == (
        fake_reference(4),
        "human",
        "1.1",
    )
    assert (args.no_rype_index, args.no_minimap2_index) == (False, True)
    assert (args.rype_w, args.minimap2_preset, args.no_watch, args.mem_gb) == (
        30,
        None,
        False,
        None,
    )


# =============================================================================
# derive-genome-subset
# =============================================================================


async def _derive_subset(*, submit_status=202, ids=("G000000001", "G000000002")):
    from qiita_control_plane.cli._reference_derivation import do_genome_subset_derive

    transport, calls = _transport([], submit_status=submit_status)
    async with httpx.AsyncClient(transport=transport, base_url="http://cp.test") as http:
        result = await do_genome_subset_derive(
            http=http,
            token="t",
            source_reference_idx=SOURCE,
            name="web-of-life",
            version="3-rc4-ani95",
            genome_source="genbank",
            genome_source_ids=list(ids),
            poll_interval_seconds=0,
        )
    return result, calls


async def test_derive_genome_subset_derives_then_submits_the_workflow():
    from qiita_control_plane.cli._reference_derivation import (
        GENOME_SUBSET_DERIVE_ACTION_ID,
        GENOME_SUBSET_DERIVE_ACTION_VERSION,
    )

    result, calls = await _derive_subset()
    assert [(m, p) for m, p, _ in calls] == [
        ("POST", URL_REFERENCE_DERIVE_GENOME_SUBSET.format(reference_idx=SOURCE)),
        ("POST", URL_WORK_TICKET_PREFIX),
        ("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=TICKET)),
    ]
    assert calls[0][2] == {
        "name": "web-of-life",
        "version": "3-rc4-ani95",
        "genome_source": "genbank",
        "genome_source_ids": ["G000000001", "G000000002"],
    }
    assert _submitted(calls) == {
        "action_id": GENOME_SUBSET_DERIVE_ACTION_ID,
        "action_version": GENOME_SUBSET_DERIVE_ACTION_VERSION,
        "scope_target": {"kind": ScopeTargetKind.REFERENCE, "reference_idx": DERIVED},
        "action_context": {"source_reference_idx": SOURCE},
    }
    assert (result["reference_idx"], result["work_ticket_idx"]) == (DERIVED, TICKET)


async def test_derive_genome_subset_names_the_reference_a_failed_submit_leaves(caplog):
    with caplog.at_level(logging.ERROR), pytest.raises(httpx.HTTPStatusError):
        await _derive_subset(submit_status=422)
    assert f"reference {DERIVED}" in caplog.text
    assert "reference-genome-subset-derive" in caplog.text


def test_genome_list_reads_one_id_per_line(tmp_path):
    from qiita_control_plane.cli._reference_derivation import read_genome_list

    path = tmp_path / "list.txt"
    path.write_text("G000000001\n\n G000000002 \n  \n")
    assert read_genome_list(str(path)) == ["G000000001", "G000000002"]
    path.write_text("G000000001\td__Bacteria;p__X\n")
    with pytest.raises(ValueError, match="more than one genome id"):
        read_genome_list(str(path))
    path.write_text("\n\n")
    with pytest.raises(ValueError, match="names no genome"):
        read_genome_list(str(path))


def test_user_parser_wires_derive_genome_subset():
    from qiita_control_plane.cli import _reference_derivation as rd
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(
        [
            "reference",
            "derive-genome-subset",
            "--source-reference",
            *fake_reference(18),
            "--name",
            "web-of-life",
            "--version",
            "3-rc4-ani95",
            "--genome-source",
            "genbank",
            "--genome-list",
            "ani95.txt",
        ]
    )
    assert args.handler is rd._handle_derive_genome_subset
    assert (args.source_reference, args.name, args.version) == (
        fake_reference(18),
        "web-of-life",
        "3-rc4-ani95",
    )
    assert (args.genome_source, args.genome_list, args.no_watch) == ("genbank", "ani95.txt", False)
