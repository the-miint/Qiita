import json
from datetime import UTC, datetime

import pytest
from pydantic import TypeAdapter, ValidationError

from qiita_common.models import PrepSampleQcCheck
from qiita_common.models.prep_sample_qc_check import QcCheckResult


def test_strict_sidecar_accepts_json_ints_for_floats_and_nulls():
    (row,) = TypeAdapter(list[QcCheckResult]).validate_json(
        '[{"prep_sample_idx": 1, "check": "data_type", "severity": "info",'
        ' "threshold": 1, "measured_value": null, "reason": null}]'
    )
    assert row.threshold == 1.0
    assert row.measured_value is None
    assert row.reason is None


@pytest.mark.parametrize("metrics", ['{"k": 1}', "null", None])
def test_strict_sidecar_accepts_metrics_object_null_or_absent(metrics):
    extra = "" if metrics is None else f', "metrics": {metrics}'
    (row,) = TypeAdapter(list[QcCheckResult]).validate_json(
        f'[{{"prep_sample_idx": 1, "check": "data_type", "severity": "info"{extra}}}]'
    )
    assert row.metrics == (json.loads(metrics) if metrics else None)


@pytest.mark.parametrize("metrics", ["[1]", "3", '"x"'])
def test_strict_sidecar_rejects_non_object_metrics(metrics):
    with pytest.raises(ValidationError, match="metrics"):
        TypeAdapter(list[QcCheckResult]).validate_json(
            '[{"prep_sample_idx": 1, "check": "data_type", "severity": "info",'
            f' "metrics": {metrics}}}]'
        )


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
    metric = {
        "n_sampled": 10,
        "fractions": {
            "marker_16s": 1.0,
            "marker_18s": 0.0,
            "marker_23s_28s": 0.0,
            "marker_5s_5_8s": 0.0,
            "unclassified": 0.0,
        },
        "dominant_class": "marker_16s",
        "marker_reference_idx": {
            "marker_16s": 1,
            "marker_18s": 2,
            "marker_23s_28s": 3,
            "marker_5s_5_8s": 4,
        },
    }
    row = PrepSampleQcCheck.model_validate(base | {"data_type_metric": metric})
    assert row.data_type_metric.dominant_class == "marker_16s"
