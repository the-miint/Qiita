"""Unit tests for the golay-demux submission CLI (cli/user/amplicon.py).

Two surfaces, pure-unit (no Postgres):
  * `_read_amplicon_preflight_rows` — the preflight reader (kl-run-preflight's
    `get_amplicon_sample_info`), exercised end-to-end against the committed migrated
    preflight SQLite (good_amplicon_v1.sqlite.gz).
  * `_handle_submit_golay_demux` — the full submit flow, HTTP mocked, asserting the
    run/pool/sample setup and the ONE pool-scoped golay-demux ticket, including the
    barcode_map and the CP-resolved bcl_input_dir carried in action_context.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import httpx
import pytest

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main
from qiita_control_plane.cli.user.amplicon import _read_amplicon_preflight_rows
from qiita_control_plane.testing.parser import RaisingParser

_RUN_ID = "20260925_SL00377_0008_ASC2267726-SC3"
_RESOLVED_BCL_DIR = f"/sequencing/{_RUN_ID}"
_FIXTURE_SAMPLE_IDENTITIES_SQL = "SELECT biosample_accession, matrix_tube_id FROM input_sample"


# ---------------------------------------------------------------------------
# _read_amplicon_preflight_rows — the preflight reader, against a REAL preflight
# ---------------------------------------------------------------------------


def test_read_amplicon_preflight_rows_v1(build_amplicon_preflight):
    db = build_amplicon_preflight()
    rows = _read_amplicon_preflight_rows(db.read_bytes(), db, RaisingParser())

    assert len(rows) == 181
    # Every row carries a Golay barcode + its orientation flag, keyed to a resolved
    # biosample/bioproject accession.
    assert all(r.barcode for r in rows)
    assert all(r.barcodes_are_rc is True for r in rows)  # EMP 515rcbc set
    assert all(r.refs.biosample.biosample_accession.startswith("BIO_") for r in rows)
    assert all(r.refs.primary_project.bioproject_accession.startswith("PRJNA") for r in rows)
    # prepped_sample_idx is the unique pool-item key.
    assert len({r.prepped_sample_idx for r in rows}) == len(rows)


def test_read_amplicon_preflight_rows_fails_on_missing_accession(build_amplicon_preflight):
    """A preflight without the required biosample/bioproject accessions fails
    fast: `get_amplicon_sample_info` raises and the CLI surfaces its message."""
    db = build_amplicon_preflight(populate_accessions=False)
    with pytest.raises(RaisingParser.Error):
        _read_amplicon_preflight_rows(db.read_bytes(), db, RaisingParser())


_LEGACY_CSV = Path(__file__).resolve().parent / "data" / "good_standard_metagv100.csv"


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(b"this is not a sqlite file", id="text"),
        pytest.param(_LEGACY_CSV.read_bytes(), id="legacy-csv"),
    ],
)
def test_read_amplicon_preflight_rows_rejects_non_sqlite(tmp_path, content):
    """Tests the case where the pre-flight is not a SQLite, a legacy CSV sheet
    included: the runner loads the stored blob as SQLite only, so the CLI refuses it
    before any request."""
    bad = tmp_path / "not.db"
    bad.write_bytes(content)
    with pytest.raises(RaisingParser.Error, match="cannot load preflight SQLite"):
        _read_amplicon_preflight_rows(bad.read_bytes(), bad, RaisingParser())


# ---------------------------------------------------------------------------
# _handle_submit_golay_demux — the full submit flow, HTTP mocked
# ---------------------------------------------------------------------------


def _stub_submit_flow(monkeypatch, captured: dict) -> None:
    """Route each POST/GET of the submit flow to a canned response, recording every
    request. /run-folder/inspect resolves the run id to a bcl_input_dir + instrument
    facts; accession lookups resolve everything; the pool roster starts empty so
    every sample is created."""
    captured["requests"] = []
    counter = {"sample": 0}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["requests"].append({"method": method, "url": url, "json": json})

        def resp(status, body):
            return httpx.Response(status, json=body, request=httpx.Request(method, url))

        if url.endswith("/auth/whoami"):
            return resp(200, {"kind": "human", "principal_idx": 7})
        if url.endswith("/run-folder/inspect"):
            return resp(
                200,
                {
                    "path": _RESOLVED_BCL_DIR,
                    "platform": "illumina",
                    "illumina": {
                        "instrument_run_id": _RUN_ID,
                        "instrument_model": "Illumina MiSeq i100",
                    },
                },
            )
        if url.endswith("/biosample/resolve-roster"):
            rows = [
                {
                    "item_id": r["item_id"],
                    "biosample_idx": 1000 + i,
                    "primary_study_idx": 2000,
                    "secondary_study_idxs": [],
                }
                for i, r in enumerate(json["rows"])
            ]
            return resp(200, {"rows": rows})
        if url.endswith("/sequenced-pool"):
            return resp(201, {"sequenced_pool_idx": 50})
        if url.rstrip("/").endswith("/sequencing-run"):
            return resp(201, {"sequencing_run_idx": 40})
        if url.endswith("/sequenced-sample/list"):  # pool roster GET (empty → all created)
            return resp(200, {"samples": []})
        if "/sequenced-pool/" in url and url.endswith("/sequenced-sample"):  # create
            counter["sample"] += 1
            n = counter["sample"]
            return resp(201, {"prep_sample_idx": 100 + n, "sequenced_sample_idx": 200 + n})
        if url.endswith("/work-ticket"):
            return resp(201, {"work_ticket_idx": 999})
        raise AssertionError(f"unexpected request to {url}")

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")


def test_submit_golay_demux_builds_barcode_map_and_one_ticket(
    monkeypatch, capsys, build_amplicon_preflight
):
    db = build_amplicon_preflight()

    captured: dict = {}
    _stub_submit_flow(monkeypatch, captured)

    rc = main(
        [
            "--base-url",
            "https://q.example.test",
            "submit-golay-demux",
            "--instrument-run-id",
            _RUN_ID,
            "--preflight-blob",
            str(db),
            "--prep-protocol-idx",
            "5",
        ]
    )
    assert rc == 0

    ticket_posts = [
        r
        for r in captured["requests"]
        if r["method"] == "POST" and r["url"].endswith("/work-ticket")
    ]
    # Pool-scoped: exactly ONE golay-demux ticket for the whole pool.
    assert len(ticket_posts) == 1
    ctx = ticket_posts[0]["json"]["action_context"]
    # The CP-resolved run folder (from /run-folder/inspect), not a submitter path.
    assert ctx["bcl_input_dir"] == _RESOLVED_BCL_DIR
    assert ctx["amplicon"] is True
    assert "index_reads_path" not in ctx  # the run-id flow carries no FASTQ paths

    barcode_map = ctx["barcode_map"]
    assert len(barcode_map) == 181
    # Each entry pairs a created prep_sample_idx with its Golay barcode + orientation.
    assert all(set(e) == {"prep_sample_idx", "barcode", "barcodes_are_rc"} for e in barcode_map)
    assert all(e["barcodes_are_rc"] is True for e in barcode_map)
    assert all(e["prep_sample_idx"] >= 101 for e in barcode_map)
    assert all(e["barcode"] for e in barcode_map)

    # The run row used the id + model the CP read from RunInfo.xml via inspect.
    run_posts = [
        r
        for r in captured["requests"]
        if r["method"] == "POST" and r["url"].rstrip("/").endswith("/sequencing-run")
    ]
    assert len(run_posts) == 1
    assert run_posts[0]["json"]["instrument_run_id"] == _RUN_ID
    assert run_posts[0]["json"]["instrument_model"] == "Illumina MiSeq i100"

    # Each summary entry names its biosample by exactly the identifiers stored
    with closing(sqlite3.connect(db)) as conn:
        identities = conn.execute(_FIXTURE_SAMPLE_IDENTITIES_SQL).fetchall()
    expected_biosamples = sorted(
        (
            {"biosample_accession": accession, "matrix_tube_id": tube}
            for accession, tube in identities
        ),
        key=lambda b: b["biosample_accession"],
    )
    summary = json.loads(capsys.readouterr().out)
    actual_biosamples = sorted(
        (s["biosample"] for s in summary["sequenced_samples"]),
        key=lambda b: b["biosample_accession"],
    )
    assert actual_biosamples == expected_biosamples


def _golay_argv(db, *extra: str) -> list[str]:
    return [
        "--base-url",
        "https://q.example.test",
        "submit-golay-demux",
        "--instrument-run-id",
        _RUN_ID,
        "--preflight-blob",
        str(db),
        "--prep-protocol-idx",
        "5",
        *extra,
    ]


def _golay_ticket_body(captured: dict) -> dict:
    (post,) = [
        r
        for r in captured["requests"]
        if r["method"] == "POST" and r["url"].endswith("/work-ticket")
    ]
    return post["json"]


def test_submit_golay_demux_alone_chains_nothing(monkeypatch, build_amplicon_preflight):
    captured: dict = {}
    _stub_submit_flow(monkeypatch, captured)
    assert main(_golay_argv(build_amplicon_preflight())) == 0
    assert "on_success" not in _golay_ticket_body(captured)


def test_submit_golay_demux_chains_a_follow_on(monkeypatch, build_amplicon_preflight):
    """The --then-* flags put the named follow-on on the golay-demux ticket."""
    captured: dict = {}
    _stub_submit_flow(monkeypatch, captured)
    argv = _golay_argv(
        build_amplicon_preflight(),
        "--then-action-id",
        "amplicon",
        "--then-action-version",
        "1.0.0",
        "--then-context-json",
        '{"trim": 150, "sortmerna_reference_idx": 4}',
    )
    assert main(argv) == 0
    assert _golay_ticket_body(captured)["on_success"] == {
        "action_id": "amplicon",
        "action_version": "1.0.0",
        "action_context": {"trim": 150, "sortmerna_reference_idx": 4},
    }


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (("--then-action-id", "amplicon"), "--then-action-version"),
        (("--then-context-json", '{"trim": 150}'), "--then-action-id"),
        (
            (
                "--then-action-id",
                "amplicon",
                "--then-action-version",
                "1.0.0",
                "--then-context-json",
                "[150]",
            ),
            "--then-context-json must be a JSON object",
        ),
    ],
    ids=["no-version", "context-only", "context-not-an-object"],
)
def test_submit_golay_demux_refuses_an_incomplete_follow_on(
    monkeypatch, build_amplicon_preflight, capsys, extra, message
):
    """An incomplete or malformed follow-on is refused before any network call."""
    captured: dict = {}
    _stub_submit_flow(monkeypatch, captured)
    with pytest.raises(SystemExit) as exc:
        main(_golay_argv(build_amplicon_preflight(), *extra))
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
    assert captured["requests"] == []


def test_submit_golay_demux_requires_run_id(monkeypatch, build_amplicon_preflight):
    """--instrument-run-id is required; without it argparse exits 2 before any
    network call (there is no run folder to resolve otherwise)."""
    db = build_amplicon_preflight()

    captured: dict = {}
    _stub_submit_flow(monkeypatch, captured)

    with pytest.raises(SystemExit) as ei:
        main(
            [
                "--base-url",
                "https://q.example.test",
                "submit-golay-demux",
                "--preflight-blob",
                str(db),
                "--prep-protocol-idx",
                "5",
            ]
        )
    assert ei.value.code == 2  # argparse required-arg exit code
    assert captured["requests"] == []
