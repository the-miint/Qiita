import json
from datetime import UTC, datetime

import pytest
from pydantic import TypeAdapter, ValidationError

from qiita_common.models import PrepSampleQcCheck
from qiita_common.models.prep_sample_qc_check import QcCheckResult
from qiita_common.qc_metrics import DataTypeMetrics


def test_strict_sidecar_accepts_json_ints_for_floats_and_nulls():
    (row,) = TypeAdapter(list[QcCheckResult]).validate_json(
        '[{"prep_sample_idx": 1, "check": "data_type", "severity": "info",'
        ' "threshold": 1, "measured_value": null, "reason": null}]'
    )
    assert row.threshold == 1.0
    assert row.measured_value is None
    assert row.reason is None


_METRIC = {
    "n_sampled": 10,
    "fractions": {
        "marker_16s": 1.0,
        "marker_18s": 0.0,
        "marker_23s_28s": 0.0,
        "marker_5s_5_8s": 0.0,
        "unclassified": 0.0,
    },
    "dominant_class": "marker_16s",
    "rfam_release": "15.1",
    "model_sha256": "0" * 64,
}


def _sidecar(metrics: str | None) -> str:
    extra = "" if metrics is None else f', "metrics": {metrics}'
    return f'[{{"prep_sample_idx": 1, "check": "data_type", "severity": "info"{extra}}}]'


def test_strict_sidecar_parses_metrics_into_the_data_type_model():
    (row,) = TypeAdapter(list[QcCheckResult]).validate_json(_sidecar(json.dumps(_METRIC)))
    assert row.metrics == DataTypeMetrics.model_validate(_METRIC)


@pytest.mark.parametrize("metrics", ["null", None])
def test_strict_sidecar_accepts_null_or_absent_metrics(metrics):
    (row,) = TypeAdapter(list[QcCheckResult]).validate_json(_sidecar(metrics))
    assert row.metrics is None


@pytest.mark.parametrize(
    "metrics",
    ["[1]", "3", '"x"', '{"k": 1}', json.dumps(_METRIC | {"n_sampled": 0})],
)
def test_strict_sidecar_rejects_metrics_the_data_type_model_refuses(metrics):
    """The wire parse is where a malformed metrics object is refused, before any write."""
    with pytest.raises(ValidationError, match="metrics"):
        TypeAdapter(list[QcCheckResult]).validate_json(_sidecar(metrics))


def test_check_row_carries_a_data_type_metric_or_none():
    base = {
        "check": "data_type",
        "severity": "info",
        "reason": None,
        "mask_idx": None,
        "alignment_idx": None,
        "measured_value": None,
        "threshold": None,
        "work_ticket_idx": 1,
        "created_at": datetime.now(UTC),
        "state": "current",
        "invalidated_at": None,
        "invalidation_reason": None,
    }
    assert (
        PrepSampleQcCheck.model_validate(base | {"data_type_metric": None}).data_type_metric is None
    )
    row = PrepSampleQcCheck.model_validate(base | {"data_type_metric": _METRIC})
    assert row.data_type_metric.dominant_class == "marker_16s"
