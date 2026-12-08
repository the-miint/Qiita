"""Unit tests for the host-contig-flag CLI (no DB, no server).

`add` / `remove` (system_admin `reference:exclusion:write`) live under
`qiita-admin reference host-contig-flag`; `list` (`reference:read`) lives under
`qiita reference host-contig-flag`. httpx.request is patched to assert each
subcommand's method, URL, and body.
"""

import uuid

import httpx
import pytest
from qiita_common.api_paths import (
    URL_REFERENCE_HOST_CONTIG_FLAG,
    URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
)


def _fake_request_capturing(captured, response_json):
    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        captured["params"] = params
        return httpx.Response(200, json=response_json, request=httpx.Request(method, url))

    return fake_request


def _url(reference_idx: int) -> str:
    return f"http://cp{URL_REFERENCE_HOST_CONTIG_FLAG.format(reference_idx=reference_idx)}"


def test_add_posts_accessions(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    hcf._flag_via_route(
        "http://cp",
        "qk_admin",
        reference_idx=4,
        accessions=["chrEBV", "HG02738#2#JBJXQK010000057.1"],
        feature_idxs=None,
        reason="EBV",
    )
    assert captured["method"] == "POST"
    assert captured["url"] == _url(4)
    assert captured["json"] == {
        "accessions": ["chrEBV", "HG02738#2#JBJXQK010000057.1"],
        "reason": "EBV",
    }


def test_add_posts_feature_idxs(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    hcf._flag_via_route(
        "http://cp", "qk_admin", reference_idx=4, accessions=None, feature_idxs=[7], reason="r"
    )
    assert captured["json"] == {"feature_idxs": [7], "reason": "r"}


def test_remove_posts_to_unflag(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    hcf._unflag_via_route(
        "http://cp", "qk_admin", reference_idx=4, accessions=["chrEBV"], feature_idxs=None
    )
    assert captured["method"] == "POST"
    assert captured["url"] == (
        f"http://cp{URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG.format(reference_idx=4)}"
    )
    assert captured["json"] == {"accessions": ["chrEBV"]}


def test_list_gets_with_history_flag(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, []))
    assert hcf._list_via_route("http://cp", "qk_admin", 4, include_unflagged=True) == []
    assert captured["method"] == "GET"
    assert captured["url"] == _url(4)
    assert captured["params"] == {"include_unflagged": "true"}


def test_accession_file_is_read_one_per_line(tmp_path):
    from qiita_control_plane.cli import _host_contig_flag as hcf

    path = tmp_path / "flags.txt"
    path.write_text("# EBV screen 2026-12\nchrEBV\n\nHG02738#2#JBJXQK010000057.1\n")
    assert hcf._read_accession_file(path) == ["chrEBV", "HG02738#2#JBJXQK010000057.1"]


def test_admin_parser_wires_add_and_remove():
    from qiita_control_plane.cli import _host_contig_flag as hcf
    from qiita_control_plane.cli.admin import _build_parser

    parser = _build_parser()
    add = parser.parse_args(
        [
            "reference",
            "host-contig-flag",
            "add",
            "--reference-idx",
            "4",
            "--accession",
            "chrEBV",
            "--accession",
            "HG02738#2#JBJXQK010000057.1",
            "--reason",
            "EBV",
        ]
    )
    assert add.handler is hcf._handle_add
    assert add.accessions == ["chrEBV", "HG02738#2#JBJXQK010000057.1"]
    assert add.reference_idx == 4 and add.reason == "EBV"

    remove = parser.parse_args(
        ["reference", "host-contig-flag", "remove", "--reference-idx", "4", "--feature-idx", "7"]
    )
    assert remove.handler is hcf._handle_remove
    assert remove.feature_idxs == [7]


@pytest.mark.parametrize(
    "argv",
    [
        # no target
        ["--reference-idx", "4", "--reason", "r"],
        # two target kinds
        ["--reference-idx", "4", "--accession", "a", "--feature-idx", "7", "--reason", "r"],
        # no reason
        ["--reference-idx", "4", "--accession", "a"],
    ],
)
def test_admin_add_rejects_bad_argv(argv):
    from qiita_control_plane.cli.admin import _build_parser

    with pytest.raises(SystemExit):
        _build_parser().parse_args(["reference", "host-contig-flag", "add", *argv])


def test_user_parser_wires_list_only():
    from qiita_control_plane.cli import _host_contig_flag as hcf
    from qiita_control_plane.cli.user._parser import _build_parser

    parser = _build_parser()
    lst = parser.parse_args(["reference", "host-contig-flag", "list", "--reference-idx", "4"])
    assert lst.handler is hcf._handle_list
    assert lst.include_unflagged is False

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "reference",
                "host-contig-flag",
                "add",
                "--reference-idx",
                "4",
                "--accession",
                "a",
                "--reason",
                "r",
            ]
        )


def _parse_add_with_file(path):
    from qiita_control_plane.cli.admin import _build_parser

    parser = _build_parser()
    args = parser.parse_args(
        [
            "reference",
            "host-contig-flag",
            "add",
            "--reference-idx",
            "4",
            "--accession-file",
            str(path),
            "--reason",
            "EBV",
        ]
    )
    return args, parser


def test_add_with_missing_accession_file_is_a_usage_error(tmp_path, monkeypatch, capsys):
    from qiita_control_plane.cli import _common

    def _never(*_a, **_k):
        raise AssertionError("no HTTP call may be made")

    monkeypatch.setattr(_common.httpx, "request", _never)
    args, parser = _parse_add_with_file(tmp_path / "absent.txt")
    with pytest.raises(SystemExit) as exc:
        args.handler(args, parser)
    assert exc.value.code == 2
    assert "absent.txt" in capsys.readouterr().err


def test_add_with_comment_only_accession_file_is_a_usage_error(tmp_path, monkeypatch, capsys):
    from qiita_control_plane.cli import _common

    def _never(*_a, **_k):
        raise AssertionError("no HTTP call may be made")

    monkeypatch.setattr(_common.httpx, "request", _never)
    path = tmp_path / "flags.txt"
    path.write_text("# nothing yet\n\n")
    args, parser = _parse_add_with_file(path)
    with pytest.raises(SystemExit):
        args.handler(args, parser)
    assert "names no accession" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# add --sequence-file / --contig / --mask-bed
# ---------------------------------------------------------------------------

_HUMAN = "ACGTTGCAAGGCTTACCGGATTACAGGCATGAGCCACCGCGCCCGGCC" * 4
_CONTAMINATED = "TTGACCAGGTCAGTCCATGGACGTTACCGATCAGGTCCAATGCATGCC" * 4


def _revcomp(seq: str) -> str:
    from qiita_control_plane.miint import connect_with_miint

    conn = connect_with_miint()
    try:
        return conn.execute("SELECT sequence_dna_reverse_complement(?)", [seq]).fetchone()[0]
    finally:
        conn.close()


def _write_fasta(path, records: dict[str, str]):
    path.write_text("".join(f">{name} a description\n{seq}\n" for name, seq in records.items()))
    return path


def test_sequence_file_records_hash_as_a_load_mints_them(tmp_path):
    """The canonical hash is the one a load mints the member under, so a record and its
    reverse complement resolve the same member; the oriented hash tells their strands
    apart, which is what the mask intervals are counted on. A soft-masked record
    hashes as its upper case, as a load stores it. The oriented hash is checked
    against a plain md5, independently of the expression that computes it."""
    import hashlib

    from qiita_control_plane.cli import _host_contig_flag as hcf
    from qiita_control_plane.testing.db_seeds import canonical_sequence_hashes

    fasta = _write_fasta(
        tmp_path / "contigs.fa",
        {"fwd": _CONTAMINATED.lower(), "rev": _revcomp(_CONTAMINATED), "chr1": _HUMAN},
    )
    by_name = {r["contig_name"]: r for r in hcf._hash_fasta_records(fasta, None)}
    assert sorted(by_name) == ["chr1", "fwd", "rev"]
    (expected,) = canonical_sequence_hashes([_CONTAMINATED])
    assert by_name["fwd"]["sequence_hash"] == by_name["rev"]["sequence_hash"] == str(expected)
    assert by_name["fwd"]["oriented_sequence_hash"] == str(
        uuid.UUID(hashlib.md5(_CONTAMINATED.encode()).hexdigest())
    )
    assert by_name["rev"]["oriented_sequence_hash"] != by_name["fwd"]["oriented_sequence_hash"]
    assert by_name["chr1"]["sequence_length_bp"] == len(_HUMAN)


def test_contig_selects_records_of_the_sequence_file(tmp_path):
    from qiita_control_plane.cli import _host_contig_flag as hcf

    fasta = _write_fasta(tmp_path / "a.fa", {"chr1": _HUMAN, "chrEBV": _CONTAMINATED})
    assert [r["contig_name"] for r in hcf._hash_fasta_records(fasta, ["chrEBV"])] == ["chrEBV"]
    with pytest.raises(ValueError, match="no record named"):
        hcf._hash_fasta_records(fasta, ["chrEBV", "chrNOPE"])


def test_sequence_file_with_a_repeated_header_is_refused(tmp_path):
    from qiita_control_plane.cli import _host_contig_flag as hcf

    fasta = tmp_path / "a.fa"
    fasta.write_text(f">x\n{_HUMAN}\n>x\n{_CONTAMINATED}\n")
    with pytest.raises(ValueError, match="repeats"):
        hcf._hash_fasta_records(fasta, None)


def test_mask_bed_reads_bed_intervals(tmp_path):
    from qiita_control_plane.cli import _host_contig_flag as hcf

    bed = tmp_path / "m.bed"
    bed.write_text(
        "track name=ebv\n# a comment\n\nHG#2#c1\t292\t23647\tEBV\nHG#2#c1 30000 30100\nc2\t0\t5\n"
    )
    assert hcf._read_mask_bed(bed) == {
        "HG#2#c1": [
            {"start_bp": 292, "stop_bp": 23647},
            {"start_bp": 30000, "stop_bp": 30100},
        ],
        "c2": [{"start_bp": 0, "stop_bp": 5}],
    }


@pytest.mark.parametrize("text", ["c1\t10\n", "c1\tten\t20\n", "# only a comment\n"])
def test_mask_bed_refuses_what_it_cannot_read(tmp_path, text):
    from qiita_control_plane.cli import _host_contig_flag as hcf

    bed = tmp_path / "m.bed"
    bed.write_text(text)
    with pytest.raises(ValueError):
        hcf._read_mask_bed(bed)


def _run_add(argv, monkeypatch):
    """Parse and run `add`, returning the body it POSTed."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.admin import _build_parser

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    monkeypatch.setattr(_common, "read_token", lambda *_a, **_k: "qk_admin")
    parser = _build_parser()
    args = parser.parse_args(
        ["reference", "host-contig-flag", "add", "--reference-idx", "4", *argv]
    )
    args.handler(args, parser)
    return captured


def test_add_posts_whole_and_masked_contigs_from_a_fasta_and_bed(tmp_path, monkeypatch):
    fasta = _write_fasta(tmp_path / "a.fa", {"chrEBV": _CONTAMINATED, "HG#2#c1": _HUMAN})
    bed = tmp_path / "m.bed"
    bed.write_text("HG#2#c1\t10\t20\n")
    captured = _run_add(
        ["--sequence-file", str(fasta), "--mask-bed", str(bed), "--reason", "EBV"], monkeypatch
    )
    assert captured["url"].endswith(_url(4).removeprefix("http://cp"))
    by_name = {s["contig_name"]: s for s in captured["json"]["sequences"]}
    assert "mask_intervals" not in by_name["chrEBV"]
    assert by_name["HG#2#c1"]["mask_intervals"] == [{"start_bp": 10, "stop_bp": 20}]
    assert captured["json"]["reason"] == "EBV"


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--accession", "chrEBV", "--mask-bed", "m.bed"], "name records of --sequence-file"),
        (["--sequence-file", "a.fa", "--mask-bed", "other.bed"], "not flagged"),
        (["--sequence-file", "a.fa", "--contig", "chrNOPE"], "no record named"),
        (["--sequence-file", "absent.fa"], "absent.fa"),
    ],
    ids=["bed-without-fasta", "bed-names-another-contig", "unknown-contig", "missing-fasta"],
)
def test_add_with_a_bad_sequence_file_or_bed_is_a_usage_error(
    tmp_path, monkeypatch, capsys, argv, message
):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.admin import _build_parser

    def _never(*_a, **_k):
        raise AssertionError("no HTTP call may be made")

    monkeypatch.setattr(_common.httpx, "request", _never)
    monkeypatch.chdir(tmp_path)
    _write_fasta(tmp_path / "a.fa", {"chrEBV": _CONTAMINATED})
    (tmp_path / "m.bed").write_text("chrEBV\t1\t5\n")
    (tmp_path / "other.bed").write_text("elsewhere\t1\t5\n")
    parser = _build_parser()
    args = parser.parse_args(
        ["reference", "host-contig-flag", "add", "--reference-idx", "4", *argv, "--reason", "r"]
    )
    with pytest.raises(SystemExit) as exc:
        args.handler(args, parser)
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


def test_add_with_an_unparseable_sequence_file_is_a_usage_error(tmp_path, monkeypatch, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.admin import _build_parser

    def _never(*_a, **_k):
        raise AssertionError("no HTTP call may be made")

    monkeypatch.setattr(_common.httpx, "request", _never)
    bad = tmp_path / "bad.fa"
    bad.write_text("not a fasta\n")
    parser = _build_parser()
    args = parser.parse_args(
        ["reference", "host-contig-flag", "add", "--reference-idx", "4"]
        + ["--sequence-file", str(bad), "--reason", "r"]
    )
    with pytest.raises(SystemExit) as exc:
        args.handler(args, parser)
    assert exc.value.code == 2
    assert "--sequence-file" in capsys.readouterr().err
