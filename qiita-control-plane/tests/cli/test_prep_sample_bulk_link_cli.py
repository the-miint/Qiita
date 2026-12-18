"""`qiita prep-sample bulk-link`: the request it sends for a TSV file or a pool, and
how it reports a refusal."""

import json
from pathlib import Path

import pytest
from qiita_common.api_paths import URL_PREP_SAMPLE_BULK_LINK_BY_STUDY

from qiita_control_plane.cli.user import main

from .conftest import _stub_post

_BASE = "https://q.example.test"
_STUDY_IDX = 7
_URL = _BASE + URL_PREP_SAMPLE_BULK_LINK_BY_STUDY.format(study_idx=_STUDY_IDX)


def _argv(*selector: str) -> list[str]:
    return [
        "--base-url",
        _BASE,
        "prep-sample",
        "bulk-link",
        "--study-idx",
        str(_STUDY_IDX),
        *selector,
    ]


def _tsv(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "prep_samples.tsv"
    path.write_text(text, encoding="utf-8")
    return path


def test_a_tsv_file_sends_its_prep_sample_idx_column(monkeypatch, tmp_path, capsys):
    """Every row's prep_sample_idx, padding stripped, rides one request as ints; the
    other column is ignored and the answer is printed as JSON."""
    answer = {"linked": [41], "already_linked": [42], "not_in_study": [], "not_shareable": 0}
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=answer)
    tsv_file = _tsv(tmp_path, "prep_sample_idx\tnote\n 41 \tone\n42\t\n")

    rc = main(_argv("--tsv-file", str(tsv_file)))

    calls = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    outcome = (rc, calls, json.loads(capsys.readouterr().out))
    assert outcome == (0, [("POST", _URL, {"prep_sample_idx": [41, 42]})], answer)


def test_a_pool_sends_only_the_pool(monkeypatch, capsys):
    answer = {"linked": [41], "already_linked": [], "not_in_study": [43], "not_shareable": 0}
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=answer)

    rc = main(_argv("--sequenced-pool-idx", "25016"))

    calls = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    outcome = (rc, calls, json.loads(capsys.readouterr().out))
    assert outcome == (0, [("POST", _URL, {"sequenced_pool_idx": 25016})], answer)


@pytest.mark.parametrize(
    ("text", "fragment"),
    [
        ("biosample_idx\n41\n", "no 'prep_sample_idx' column"),
        ("prep_sample_idx\n41\nabc\n", "column 'prep_sample_idx'"),
        ("prep_sample_idx\n41\n41\n", "must not repeat"),
    ],
    ids=["no_column", "not_a_number", "repeated"],
)
def test_a_bad_file_is_refused_before_any_request(monkeypatch, tmp_path, capsys, text, fragment):
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={})

    with pytest.raises(SystemExit) as exc_info:
        main(_argv("--tsv-file", str(_tsv(tmp_path, text))))

    outcome = (exc_info.value.code, captured["requests"], fragment in capsys.readouterr().err)
    assert outcome == (2, [], True)


def test_a_refusal_lists_each_prep_sample_and_exits_1(monkeypatch, tmp_path, capsys):
    refusal = {
        "message": "1 of 2 prep_samples could not be linked",
        "problems": [{"item_id": "43", "message": "prep_sample 43 is retired"}],
    }
    _stub_post(monkeypatch, {}, response_json={"detail": refusal}, status=422)

    with pytest.raises(SystemExit) as exc_info:
        main(_argv("--tsv-file", str(_tsv(tmp_path, "prep_sample_idx\n42\n43\n"))))

    expected_stderr = (
        "error: 1 of 2 prep_samples could not be linked:\n"
        "  - prep_sample_idx=43: prep_sample 43 is retired\n"
        "nothing was linked; fix these prep_samples and re-run.\n"
    )
    assert (exc_info.value.code, capsys.readouterr().err) == (1, expected_stderr)


def test_the_two_selectors_are_exclusive(tmp_path):
    with pytest.raises(SystemExit) as exc_info:
        main(
            _argv(
                "--tsv-file",
                str(_tsv(tmp_path, "prep_sample_idx\n1\n")),
                "--sequenced-pool-idx",
                "1",
            )
        )
    assert exc_info.value.code == 2


@pytest.mark.parametrize("pool", ["0", "-3"])
def test_a_pool_idx_below_1_is_a_usage_error(monkeypatch, capsys, pool):
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={})

    with pytest.raises(SystemExit) as exc_info:
        main(_argv("--sequenced-pool-idx", pool))

    outcome = (
        exc_info.value.code,
        captured["requests"],
        "--sequenced-pool-idx" in capsys.readouterr().err,
    )
    assert outcome == (2, [], True)


def test_a_pool_link_warns_about_what_it_left_out(monkeypatch, capsys):
    answer = {"linked": [], "already_linked": [], "not_in_study": [], "not_shareable": 3}
    _stub_post(monkeypatch, {}, response_json=answer, status=200)

    rc = main(_argv("--sequenced-pool-idx", "25016"))

    captured = capsys.readouterr()
    assert (rc, json.loads(captured.out)) == (0, answer)
    assert "3 prep_sample(s) on this pool were left out" in captured.err


def test_a_pool_link_with_nothing_left_out_prints_no_warning(monkeypatch, capsys):
    answer = {"linked": [41], "already_linked": [], "not_in_study": [], "not_shareable": 0}
    _stub_post(monkeypatch, {}, response_json=answer)

    rc = main(_argv("--sequenced-pool-idx", "25016"))

    assert (rc, capsys.readouterr().err) == (0, "")
