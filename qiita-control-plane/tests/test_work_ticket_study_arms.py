"""`routes.work_ticket` refuses to import while `_STUDY_ARM_BY_TARGET_KIND` lacks a
`ScopeTargetKind`.

Each test executes the module's source as a fresh module object, which is not put in
`sys.modules`, so the imported module the app uses is left as it was.
"""

import importlib.util
from enum import StrEnum

import pytest
import qiita_common.models as models

_MODULE = "qiita_control_plane.routes.work_ticket"


def _execute_fresh() -> None:
    spec = importlib.util.find_spec(_MODULE)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))


def test_the_module_imports_with_every_kind_mapped():
    _execute_fresh()


def test_a_kind_without_a_study_arm_fails_the_import(monkeypatch):
    members = {kind.name: kind.value for kind in models.ScopeTargetKind}
    widened = StrEnum("ScopeTargetKind", members | {"PROBE_KIND": "probe_kind"})
    monkeypatch.setattr(models, "ScopeTargetKind", widened)

    with pytest.raises(RuntimeError, match="does not name every ScopeTargetKind.*probe_kind"):
        _execute_fresh()
