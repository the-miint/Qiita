"""`qiita study traditional-knowledge set`: the request it sends, and the answers it
offers. The route behavior is covered in
tests/routes/test_study_traditional_knowledge.py."""

import pytest
from qiita_common.api_paths import PATH_STUDY_PREFIX, PATH_STUDY_TRADITIONAL_KNOWLEDGE
from qiita_common.models import TraditionalKnowledgeAnswer

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main

_BASE = "https://qiita.example.test"
_STUDY_IDX = 5
_SET = ["--base-url", _BASE, "study", "traditional-knowledge", "set"]
_SET_ON_STUDY = [*_SET, "--study-idx", str(_STUDY_IDX)]


@pytest.mark.parametrize(
    "answer", [TraditionalKnowledgeAnswer.USED, TraditionalKnowledgeAnswer.NOT_USED]
)
def test_set_puts_the_answer(monkeypatch, answer):
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    calls = []

    def fake_call_with_status(method, base_url, token, path, *, json=None):
        calls.append((method, path, json))
        return {}, 200

    monkeypatch.setattr(_common, "call_with_status", fake_call_with_status)
    assert main([*_SET_ON_STUDY, "--answer", answer]) == 0
    path = f"{PATH_STUDY_PREFIX}{PATH_STUDY_TRADITIONAL_KNOWLEDGE}".format(study_idx=_STUDY_IDX)
    assert calls == [("PUT", path, {"answer": answer})]


# `unanswered` is a member the route refuses; `maybe` is not a member at all.
@pytest.mark.parametrize("answer", [TraditionalKnowledgeAnswer.UNANSWERED, "maybe"])
def test_set_offers_only_used_and_not_used(answer):
    with pytest.raises(SystemExit) as exc_info:
        main([*_SET_ON_STUDY, "--answer", answer])
    assert exc_info.value.code == 2
