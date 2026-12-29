"""`routes.work_ticket` refuses to import while `_STUDY_ARM_BY_TARGET_KIND` lacks a
`ScopeTargetKind`.

The module and everything it imports are imported once at the top of this file, so
each test's execution of the module's source finds its dependencies already loaded
and imports nothing new. That execution makes a fresh module object, which is not put
in `sys.modules`, so the imported module the app uses is left as it was;
`_execute_fresh` checks that `sys.modules` is unchanged.
"""

import importlib.util
import sys
from enum import StrEnum

import pytest
import qiita_common.models as models

import qiita_control_plane.routes.work_ticket  # noqa: F401

_MODULE = "qiita_control_plane.routes.work_ticket"


def _execute_fresh() -> None:
    before = set(sys.modules)
    try:
        spec = importlib.util.find_spec(_MODULE)
        assert spec is not None and spec.loader is not None
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
    finally:
        assert set(sys.modules) == before


def test_the_module_imports_with_every_kind_mapped():
    _execute_fresh()


def test_a_kind_without_a_study_arm_fails_the_import(monkeypatch):
    members = {kind.name: kind.value for kind in models.ScopeTargetKind}
    widened = StrEnum("ScopeTargetKind", members | {"PROBE_KIND": "probe_kind"})
    monkeypatch.setattr(models, "ScopeTargetKind", widened)

    with pytest.raises(RuntimeError, match="does not name every ScopeTargetKind.*probe_kind"):
        _execute_fresh()
