"""Unit tests (no DB, no HTTP) for `ena_import.submit.build_download_ena_study_ticket` --
the composer that opens one sequenced_pool-scoped download-ena-study ticket."""

from __future__ import annotations

from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID
from qiita_common.models import ScopeTargetKind, WorkTicketCreateRequest

from qiita_control_plane.ena_import import (
    DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    build_download_ena_study_ticket,
)


def test_builds_sequenced_pool_scoped_ticket():
    """Pinned action_id/version, both pool scalars, and the accession in
    action_context. The transport is the job's to choose, so the ticket does not
    carry one."""
    req = build_download_ena_study_ticket(
        sequenced_pool_idx=7,
        sequencing_run_idx=3,
        ena_study_accession="PRJEB1234",
    )
    assert isinstance(req, WorkTicketCreateRequest)
    assert req.action_id == DOWNLOAD_ENA_STUDY_ACTION_ID
    assert req.action_version == DOWNLOAD_ENA_STUDY_ACTION_VERSION
    assert req.scope_target.kind == ScopeTargetKind.SEQUENCED_POOL
    assert req.scope_target.sequenced_pool_idx == 7
    assert req.scope_target.sequencing_run_idx == 3
    assert req.action_context == {"ena_study_accession": "PRJEB1234"}


def test_run_concurrency_is_carried_only_when_set():
    unset = build_download_ena_study_ticket(
        sequenced_pool_idx=7, sequencing_run_idx=3, ena_study_accession="PRJEB1234"
    )
    set_ = build_download_ena_study_ticket(
        sequenced_pool_idx=7,
        sequencing_run_idx=3,
        ena_study_accession="PRJEB1234",
        run_concurrency=8,
    )
    assert unset.action_context == {"ena_study_accession": "PRJEB1234"}
    assert set_.action_context == {"ena_study_accession": "PRJEB1234", "run_concurrency": 8}


def test_restriction_and_force_are_carried_only_when_set():
    base = {"sequenced_pool_idx": 7, "sequencing_run_idx": 3, "ena_study_accession": "PRJEB1"}
    plain = build_download_ena_study_ticket(**base)
    restricted = build_download_ena_study_ticket(
        **base, ena_run_accessions=["ERR2", "ERR1"], force=True
    )
    assert "ena_run_accessions" not in plain.action_context
    assert plain.force is False
    assert restricted.action_context["ena_run_accessions"] == ["ERR1", "ERR2"]
    assert restricted.force is True


def test_action_id_version_pinned_against_the_synced_workflow():
    """The pinned constants must match the on-disk workflow YAML synced into
    qiita.action -- a drift would submit tickets against a non-existent action."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[3]
    by_id = {a.action_id: a for a in load_actions(repo_root / "workflows")}
    assert "download-ena-study" in by_id, "workflows/download-ena-study/1.0.0.yaml must load"
    action = by_id["download-ena-study"]
    assert DOWNLOAD_ENA_STUDY_ACTION_ID == action.action_id
    assert DOWNLOAD_ENA_STUDY_ACTION_VERSION == action.version
