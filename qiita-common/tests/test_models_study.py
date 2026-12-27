"""StudyCreate: the explicit study_idx band and the unknown-key refusal."""

import pytest
from pydantic import ValidationError

from qiita_common.models import (
    LEGACY_IDX_RESERVED_CEILING,
    STUDY_HANDLE_MAX_LENGTH,
    StudyCreate,
    check_legacy_idx,
    names_a_study_form,
)


@pytest.mark.parametrize("study_idx", [1, LEGACY_IDX_RESERVED_CEILING - 1])
def test_study_create_accepts_study_idx_inside_reserved_band(study_idx):
    assert StudyCreate(title="t", study_idx=study_idx).study_idx == study_idx


@pytest.mark.parametrize("study_idx", [0, -1, LEGACY_IDX_RESERVED_CEILING, True, 12.0, "12"])
def test_study_create_rejects_study_idx_outside_reserved_band(study_idx):
    with pytest.raises(ValidationError, match="study_idx"):
        StudyCreate(title="t", study_idx=study_idx)


def test_study_create_study_idx_defaults_to_none():
    assert StudyCreate(title="t").study_idx is None


def test_study_create_rejects_unknown_key():
    with pytest.raises(ValidationError, match="extra_forbidden"):
        StudyCreate(title="t", study_id=10317)


@pytest.mark.parametrize("idx", [None, 1, LEGACY_IDX_RESERVED_CEILING - 1])
def test_check_legacy_idx_passes_none_and_the_band(idx):
    check_legacy_idx("study", idx)


@pytest.mark.parametrize("idx", [0, LEGACY_IDX_RESERVED_CEILING, True])
def test_check_legacy_idx_refuses_outside_the_band(idx):
    with pytest.raises(ValueError, match="explicit study idx must be in"):
        check_legacy_idx("study", idx)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("QS1", True),
        ("QS" + "9" * 19, True),
        ("41", True),
        ("9" * STUDY_HANDLE_MAX_LENGTH, True),
        ("QS" + "9" * 20, False),
        ("9" * (STUDY_HANDLE_MAX_LENGTH + 1), False),
        ("QS", False),
        ("QS4a", False),
        ("qs1", False),
        ("QB1", False),
        ("..", False),
        ("", False),
        ("-1", False),
        ("٤١", False),
    ],
)
def test_names_a_study_form(value, expected):
    assert names_a_study_form(value) is expected
