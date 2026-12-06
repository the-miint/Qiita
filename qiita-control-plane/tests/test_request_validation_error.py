"""The app's 422 handler: FastAPI's response, minus any echoed `input` it cannot carry."""

import json

import pytest
from fastapi.exceptions import RequestValidationError

from qiita_control_plane.main import _MAX_ECHOED_INPUT_BYTES, _request_validation_error


def _error(value):
    return RequestValidationError(
        [{"type": "value_error", "loc": ("body", "x"), "msg": "bad", "input": value}]
    )


async def _detail(value):
    resp = await _request_validation_error(None, _error(value))
    assert resp.status_code == 422
    return json.loads(resp.body)["detail"][0]


async def test_a_small_input_is_echoed():
    assert (await _detail([1, 2]))["input"] == [1, 2]


async def test_an_oversized_input_is_dropped():
    assert "input" not in await _detail("x" * (_MAX_ECHOED_INPUT_BYTES + 1))


@pytest.mark.parametrize("value", [float("nan"), float("inf"), {"trim": float("-inf")}])
async def test_an_input_strict_json_cannot_carry_is_dropped(value):
    assert "input" not in await _detail(value)
