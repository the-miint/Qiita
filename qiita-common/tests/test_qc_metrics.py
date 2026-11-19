"""The data-type metrics model."""

import copy

import pytest
from pydantic import ValidationError

from qiita_common.qc_metrics import (
    _FRACTION_SUM_TOLERANCE,
    DataTypeMetrics,
    MarkerClass,
    MarkerFractions,
)

_GOOD = {
    "n_sampled": 10000,
    "fractions": {
        "marker_16s": 0.75,
        "marker_18s": 0.125,
        "marker_23s_28s": 0.0,
        "marker_5s_5_8s": 0.0,
        "unclassified": 0.125,
    },
    "dominant_class": "marker_16s",
    "rfam_release": "15.1",
    "model_sha256": "b6f90923d3a2c3bb805a75ca7b70547d19dbdf0d445953c22a5c64b6e7497abd",
}


_DROP = object()


def _with(path, value):
    payload = copy.deepcopy(_GOOD)
    node = payload
    *parents, leaf = path
    for key in parents:
        node = node[key]
    if value is _DROP:
        del node[leaf]
    else:
        node[leaf] = value
    return payload


def test_accepts_a_json_decoded_payload():
    assert DataTypeMetrics.model_validate(_GOOD).dominant_class == "marker_16s"


def test_no_hit_payload_has_no_dominant_class():
    fractions = {k: 0.0 for k in _GOOD["fractions"]} | {"unclassified": 1.0}
    payload = _GOOD | {"fractions": fractions, "dominant_class": None}
    assert DataTypeMetrics.model_validate(payload).dominant_class is None


@pytest.mark.parametrize(
    "payload",
    [
        _with(["fractions", "marker_18s"], _DROP),
        _with(["fractions", "unclassified"], _DROP),
        _with(["fractions", "marker_x"], 0.0),
        _with(["extra"], 1),
        _with(["fractions", "marker_18s"], -0.125),
        _with(["fractions", "marker_18s"], 1.5),
        _with(["fractions", "marker_18s"], float("nan")),
        _with(["fractions", "marker_18s"], "0.125"),
        _with(["fractions", "marker_18s"], 0.25),
        _with(["n_sampled"], 0),
        _with(["n_sampled"], True),
        _with(["rfam_release"], _DROP),
        _with(["model_sha256"], _DROP),
        _with(["rfam_release"], "15"),
        _with(["rfam_release"], "15.1\n"),
        _with(["rfam_release"], "v15.1"),
        _with(["rfam_release"], 15.1),
        _with(["model_sha256"], "B6F90923D3A2C3BB805A75CA7B70547D19DBDF0D445953C22A5C64B6E7497ABD"),
        _with(["model_sha256"], "b6f90923"),
        _with(["model_sha256"], "b6f9" * 16 + "0"),
        _with(["model_sha256"], "b6f9" * 16 + "\n"),
        _with(["marker_reference_idx"], {"marker_16s": 1}),
        _with(["dominant_class"], "marker_18s"),
        _with(["dominant_class"], None),
        _with(["dominant_class"], "marker_99s"),
    ],
)
def test_rejects_a_bad_payload(payload):
    with pytest.raises(ValidationError):
        DataTypeMetrics.model_validate(payload)


def test_marker_models_carry_one_field_per_marker_class():
    classes = {c.value for c in MarkerClass}
    assert set(MarkerFractions.model_fields) - {"unclassified"} == classes


@pytest.mark.parametrize(
    ("scale", "accepted"), [(0.9, True), (-0.9, True), (1.1, False), (-1.1, False)]
)
def test_fraction_sum_tolerance_boundary(scale, accepted):
    unclassified = 0.125 + scale * _FRACTION_SUM_TOLERANCE
    payload = _with(["fractions", "unclassified"], unclassified)
    if accepted:
        DataTypeMetrics.model_validate(payload)
    else:
        with pytest.raises(ValidationError, match="sum to"):
            DataTypeMetrics.model_validate(payload)
