"""Each handler that reads the PAT through `_common.read_token_or_report` exits 1 with
`read_token`'s error as its one stderr line, and prints nothing to stdout, when no
token is found. Every argv below passes the handler's checks that come before the
token read, so the exit is the token read's."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from qiita_control_plane.cli import _common
from qiita_control_plane.cli import admin as admin_cli
from qiita_control_plane.cli import user as user_cli
from qiita_control_plane.cli.user._parser import _build_parser

_NO_PAT = "no PAT found (test)"
# Port 9 (discard) on loopback: a call that got past the token read would be refused,
# not sent anywhere.
_BASE = "http://127.0.0.1:9"
_DP = "grpc://127.0.0.1:9"


def _user(*argv: str) -> tuple:
    return (user_cli.main, ["--base-url", _BASE, *argv])


def _admin(*argv: str) -> tuple:
    return (admin_cli.main, ["--base-url", _BASE, *argv])


def _run_handler(argv: list[str]) -> int:
    """The user CLI's handler for `argv`, without `main`'s reference lookup, which
    reads the token itself (`resolve_reference_args`) and so exits before a handler
    whose command names a reference reaches its own token read."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    return args.handler(args, parser)


def _user_handler(*argv: str) -> tuple:
    return (_run_handler, ["--base-url", _BASE, *argv])


# Each site's argv, built in the test's tmp_path. `submit-reads` checks that its FASTQ
# exists before the token read; the test writes it.
_FASTQ = "ABC_R1.fastq"
_SITES: dict[str, Callable[[Path], tuple]] = {
    "reference derive-host": lambda tmp_path: _user_handler(
        "reference",
        "derive-host",
        "--source-reference",
        "ref-4",
        "1",
        "--name",
        "human",
        "--version",
        "1.1",
    ),
    "backfill assembly-gene-call --execute": lambda tmp_path: _admin(
        "backfill", "assembly-gene-call", "--execute"
    ),
    "backfill assembly-placement": lambda tmp_path: _admin("backfill", "assembly-placement"),
    "owner-biosample-id": lambda tmp_path: _admin(
        "owner-biosample-id", "--study-idx", "7", "--output", str(tmp_path / "owner.tsv")
    ),
    "ticket redrive": lambda tmp_path: _user("ticket", "redrive", "--execute"),
    "feature-table select": lambda tmp_path: _user(
        "feature-table",
        "select",
        "--method",
        "amplicon",
        "--study",
        "QS3",
        "--format",
        "parquet",
        "--output",
        str(tmp_path / "table.parquet"),
    ),
    "reference load": lambda tmp_path: _user(
        "reference", "load", "--name", "n", "--version", "1", "--fasta", "/a.fa"
    ),
    "reference export": lambda tmp_path: _user_handler(
        "reference",
        "export",
        "--reference",
        "wol",
        "3",
        "--genome-idx",
        "10",
        "--output-dir",
        str(tmp_path / "genomes"),
        "--data-plane-url",
        _DP,
    ),
    "submit-reads": lambda tmp_path: _user(
        "submit-reads",
        "--prep-sample-idx",
        "1",
        "--fastq",
        str(tmp_path / _FASTQ),
        "--data-plane-url",
        _DP,
    ),
    "mask export": lambda tmp_path: _user(
        "mask",
        "export",
        "--run",
        "run-7",
        "--mask-idx",
        "3",
        "--format",
        "parquet",
        "--output-dir",
        str(tmp_path / "masked"),
        "--data-plane-url",
        _DP,
    ),
    "feature-table build": lambda tmp_path: _user(
        "feature-table",
        "build",
        "--sequencing-run-idx",
        "4",
        "--sequenced-pool-idx",
        "5",
        "--alignment-idx",
        "3",
        "--coverage-threshold",
        "0.01",
        "--output",
        str(tmp_path / "ft.parquet"),
        "--data-plane-url",
        _DP,
    ),
    "submit-ena-import": lambda tmp_path: _user("submit-ena-import", "PRJEB11419"),
    "assembly export": lambda tmp_path: _user(
        "assembly",
        "export",
        "--processing-idx",
        "9",
        "--study-idx",
        "3",
        "--output-dir",
        str(tmp_path / "assembly"),
        "--data-plane-url",
        _DP,
    ),
}


@pytest.mark.parametrize("site", _SITES)
def test_a_handler_without_a_token_exits_1_with_one_stderr_line(
    site, monkeypatch, tmp_path, capsys
):
    def no_token() -> str:
        raise RuntimeError(_NO_PAT)

    monkeypatch.setattr(_common, "read_token", no_token)
    # Both admin backfills check DATABASE_URL, and assembly-gene-call PATH_SCRATCH,
    # before the token read.
    monkeypatch.setenv("DATABASE_URL", "postgresql://unused")
    monkeypatch.setenv("PATH_SCRATCH", str(tmp_path))
    (tmp_path / _FASTQ).write_text("@r\nA\n+\nI\n")
    main, argv = _SITES[site](tmp_path)

    assert main(argv) == 1
    captured = capsys.readouterr()
    assert captured.err == f"error: {_NO_PAT}\n"
    assert captured.out == ""
