"""Each handler that reads the PAT through `_common.read_token_or_report` exits 1 with
`read_token`'s error as its one stderr line, and prints nothing to stdout, when no
token is found. Every argv below passes the handler's checks that come before the
token read, so the exit is the token read's."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from pathlib import Path

import pytest

from qiita_control_plane.cli import _common, _reference_handle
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


# Each user command that reads the token to look up a reference it was given by name
# and version: a reference flag (`resolve_reference_args`, in `main` before the
# handler) or a `*reference` key of a JSON flag (`resolve_context_references`). Each
# argv passes argparse and the handler's checks that come before that read.
_REF = '{"name": "wol", "version": "3"}'
_PREFLIGHT = "preflight.duckdb"
_REFERENCE_READ_SITES: dict[str, Callable[[Path], list[str]]] = {
    "reference export": lambda tmp_path: [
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
    ],
    "reference exclusion list": lambda tmp_path: [
        "reference",
        "exclusion",
        "list",
        "--reference",
        "wol",
        "3",
    ],
    "reference host-contig-flag list": lambda tmp_path: [
        "reference",
        "host-contig-flag",
        "list",
        "--reference",
        "wol",
        "3",
    ],
    "reference derive-host": lambda tmp_path: [
        "reference",
        "derive-host",
        "--source-reference",
        "ref-4",
        "1",
        "--name",
        "human",
        "--version",
        "1.1",
    ],
    "reference derive-genome-subset": lambda tmp_path: [
        "reference",
        "derive-genome-subset",
        "--source-reference",
        "wol",
        "3",
        "--name",
        "subset",
        "--version",
        "1",
        "--genome-source",
        "refseq",
        "--genome-list",
        str(tmp_path / "genomes.txt"),
    ],
    "reference derivation": lambda tmp_path: [
        "reference",
        "derivation",
        "--reference",
        "wol",
        "3",
    ],
    "submit-host-filter-pool": lambda tmp_path: [
        "submit-host-filter-pool",
        "--sequencing-run-idx",
        "4",
        "--sequenced-pool-idx",
        "5",
        "--host-rype-reference",
        "human",
        "1",
    ],
    "submit-block-mask-pool": lambda tmp_path: [
        "submit-block-mask-pool",
        "--sequencing-run-idx",
        "4",
        "--sequenced-pool-idx",
        "5",
        "--host-minimap2-reference",
        "human",
        "1",
    ],
    "submit-align-pool": lambda tmp_path: [
        "submit-align-pool",
        "--sequencing-run-idx",
        "4",
        "--sequenced-pool-idx",
        "5",
        "--reference",
        "wol",
        "3",
        "--mask-idx",
        "2",
    ],
    "ticket submit --scope-target-json": lambda tmp_path: [
        "ticket",
        "submit",
        "--action-id",
        "a",
        "--action-version",
        "1",
        "--scope-target-json",
        f'{{"kind": "reference", "reference": {_REF}}}',
    ],
    "ticket submit --context-json": lambda tmp_path: [
        "ticket",
        "submit",
        "--action-id",
        "a",
        "--action-version",
        "1",
        "--prep-sample-idx",
        "1",
        "--context-json",
        f'{{"host_reference": {_REF}}}',
    ],
    "ticket submit --then-context-json": lambda tmp_path: [
        "ticket",
        "submit",
        "--action-id",
        "a",
        "--action-version",
        "1",
        "--prep-sample-idx",
        "1",
        "--then-action-id",
        "b",
        "--then-action-version",
        "1",
        "--then-context-json",
        f'{{"host_reference": {_REF}}}',
    ],
    "submit-golay-demux --then-context-json": lambda tmp_path: [
        "submit-golay-demux",
        "--instrument-run-id",
        "run-7",
        "--preflight-blob",
        str(tmp_path / _PREFLIGHT),
        "--prep-protocol-idx",
        "1",
        "--then-action-id",
        "b",
        "--then-action-version",
        "1",
        "--then-context-json",
        f'{{"host_reference": {_REF}}}',
    ],
}


@pytest.mark.parametrize("site", _REFERENCE_READ_SITES)
def test_a_reference_lookup_without_a_token_exits_1_with_one_stderr_line(
    site, monkeypatch, tmp_path, capsys
):
    """Exit 1 with `read_token`'s error as the one stderr line, as every other token
    read does; not argparse's usage text and exit 2."""

    def no_token() -> str:
        raise RuntimeError(_NO_PAT)

    monkeypatch.setattr(_common, "read_token", no_token)
    (tmp_path / _PREFLIGHT).write_bytes(b"not read before the token")
    (tmp_path / "genomes.txt").write_text("G000000001\n")

    with pytest.raises(SystemExit) as exc_info:
        user_cli.main(["--base-url", _BASE, *_REFERENCE_READ_SITES[site](tmp_path)])

    assert exc_info.value.code == 1
    captured = capsys.readouterr()
    assert captured.err == f"error: {_NO_PAT}\n"
    assert captured.out == ""


def _leaf_parsers(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()):
    subs = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not subs:
        yield " ".join(path), parser
    for sub in subs:
        for name, child in sub.choices.items():
            yield from _leaf_parsers(child, (*path, name))


def test_every_user_command_with_a_reference_flag_is_a_reference_read_site():
    """A command gaining a reference flag joins `_REFERENCE_READ_SITES`."""
    with_flag = {
        command
        for command, leaf in _leaf_parsers(_build_parser())
        if any(action.dest in _reference_handle._REFERENCE_DESTS for action in leaf._actions)
    }
    assert with_flag
    assert with_flag <= {site.split(" --")[0] for site in _REFERENCE_READ_SITES}


def test_every_user_json_flag_is_a_reference_read_site():
    """A command gaining a `*-json` flag joins `_REFERENCE_READ_SITES` as
    `<command> <flag>`: each such flag's object goes through
    `resolve_context_references`, which may read the token."""
    json_flags = {
        f"{command} {option}"
        for command, leaf in _leaf_parsers(_build_parser())
        for action in leaf._actions
        for option in action.option_strings
        if option.endswith("-json")
    }
    assert json_flags
    assert json_flags <= set(_REFERENCE_READ_SITES)
