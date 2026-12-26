"""`qiita study get --study-export-id` and `qiita study list --public` with no token,
against the real control plane (`cp_server`): an anonymous caller reads a public
study's public view, and a private study answers as a missing one."""

import json
import secrets

import pytest
from qiita_common.models import Tier
from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    seed_study,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph, teardown_principals


@pytest.fixture
async def studies(postgres_pool):
    """Two public studies and a private one, owned by a fresh user; yields their
    handles."""
    owner = await seed_user_principal(postgres_pool, prefix="pub-cli", suffix="owner")
    idxs: dict[str, int] = {}
    for name, tier in (("older", Tier.PUBLIC), ("private", Tier.MEMBER), ("newer", Tier.PUBLIC)):
        idxs[name] = await seed_study(
            postgres_pool,
            owner_idx=owner,
            title=f"pub-cli {name} {secrets.token_hex(4)}",
            default_tier=tier,
        )
    handles = {
        name: await fetch_export_entity_id(postgres_pool, kind=EntityKind.STUDY, entity_idx=idx)
        for name, idx in idxs.items()
    }
    yield handles
    await teardown_entity_graph(
        postgres_pool, study_idxs=list(idxs.values()), biosample_idxs=[], prep_sample_idxs=[]
    )
    await teardown_principals(postgres_pool, owner)


@pytest.fixture
def no_token(monkeypatch, tmp_path):
    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    monkeypatch.setattr(_common, "TOKEN_FILE_DEFAULT", tmp_path / "absent-token")


def test_get_by_handle_without_a_token(cp_server, studies, no_token, capsys):
    get = ["--base-url", cp_server, "study", "get", "--study-export-id"]
    assert main([*get, studies["newer"]]) == 0
    body = json.loads(capsys.readouterr().out)
    assert (body["view"], body["export_entity_id"]) == ("public", studies["newer"])
    assert "study_idx" not in body

    assert main([*get, studies["private"]]) == 1
    assert f"study {studies['private']} not found" in capsys.readouterr().err


def test_list_public_without_a_token_skips_the_private_study(cp_server, studies, no_token, capsys):
    """From the newest public study's handle, the next page is the older public one:
    the private study between them takes no row."""
    argv = ["--base-url", cp_server, "study", "list", "--public", "--limit", "1"]
    assert main([*argv, "--after-study-export-id", studies["newer"]]) == 0
    body = json.loads(capsys.readouterr().out)
    assert [row["export_entity_id"] for row in body["studies"]] == [studies["older"]]
    assert all("study_idx" not in row for row in body["studies"])
