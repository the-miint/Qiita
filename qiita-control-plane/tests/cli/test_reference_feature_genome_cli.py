"""`qiita-admin reference feature-genome-sync`: the handler around the mirror sync. The sync
itself is replaced here (the integration tier runs it against a live data plane); what
is pinned is what the operator sees, that a dry run writes nothing, where the file is
staged, and that a failed sync exits non-zero."""

from types import SimpleNamespace

import pyarrow.flight as flight
import pytest

from qiita_control_plane.cli.admin import main
from qiita_control_plane.cli.admin import reference_feature_genome as cli


@pytest.fixture
def patched(monkeypatch, tmp_path):
    seen: dict = {"sync": 4, "syncs": []}

    class _Pool:
        async def fetchval(self, sql):
            assert "qiita.feature_genome" in sql
            return 4

        async def close(self):
            seen["closed"] = True

    async def _open(url):
        return _Pool()

    async def _sync(*, pool, dest, signing_key, data_plane_url):
        seen["syncs"].append((dest, signing_key, data_plane_url))
        if isinstance(seen["sync"], Exception):
            raise seen["sync"]
        return seen["sync"]

    settings = SimpleNamespace(
        database_url="postgresql://x",
        flight_signing_key=b"k" * 32,
        data_plane_url="grpc://dp:1",
        path_scratch_staging=tmp_path / "staging",
    )
    monkeypatch.setattr(cli.Settings, "from_env", classmethod(lambda cls: settings))
    monkeypatch.setattr(cli, "open_admin_pool", _open)
    monkeypatch.setattr(cli, "sync_feature_genome_data", _sync)
    seen["staging"] = settings.path_scratch_staging
    return seen


def test_a_dry_run_counts_and_syncs_nothing(patched, capsys):
    assert main(["reference", "feature-genome-sync"]) == 0
    out = capsys.readouterr().out
    assert "qiita.feature_genome rows : 4" in out
    assert "DRY RUN" in out
    assert patched["syncs"] == []
    assert patched["closed"]


def test_execute_syncs_from_a_file_under_scratch(patched, capsys):
    assert main(["reference", "feature-genome-sync", "--execute"]) == 0
    assert "mirror rows after replace  : 4" in capsys.readouterr().out
    assert patched["syncs"] == [
        (
            patched["staging"] / "feature_genome" / "feature_genome.parquet",
            b"k" * 32,
            "grpc://dp:1",
        )
    ]


def test_a_failed_sync_exits_non_zero(patched, capsys):
    patched["sync"] = flight.FlightUnavailableError("data plane down")
    assert main(["reference", "feature-genome-sync", "--execute"]) == 1
    assert "data plane down" in capsys.readouterr().err
