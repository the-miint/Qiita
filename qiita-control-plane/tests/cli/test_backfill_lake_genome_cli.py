"""`qiita-admin backfill lake-genome`: the handler around the plan and the fill. Both
halves are replaced (`tests/integration/test_lake_genome_backfill_e2e.py` runs them
against the live data plane); what is pinned here is what the operator sees, that a
dry run fills nothing, and that a refused fill makes the command exit non-zero."""

from types import SimpleNamespace

import pyarrow as pa
import pyarrow.flight as flight
import pytest

from qiita_control_plane.backfill.lake_genome import LakeGenomePlan
from qiita_control_plane.cli.admin import backfill_lake_genome as cli
from qiita_control_plane.cli.admin import main

_RUNS = [
    {"prep_sample_idx": 1, "processing_idx": 10, "rows": 3},
    {"prep_sample_idx": 2, "processing_idx": 10, "rows": 4},
]


@pytest.fixture
def patched(monkeypatch, tmp_path):
    seen: dict = {"plan": LakeGenomePlan(runs=list(_RUNS)), "fill": None}

    class _Pool:
        async def close(self):
            seen["closed"] = True

    async def _open(url):
        seen["url"] = url
        return _Pool()

    async def _plan(*, signing_key, data_plane_url):
        seen["plan_args"] = (signing_key, data_plane_url)
        return seen["plan"]

    async def _apply(pool, plan, *, staging_root, signing_key, data_plane_url):
        seen["apply_args"] = (staging_root, signing_key, data_plane_url)
        if isinstance(seen["fill"], Exception):
            raise seen["fill"]
        return {"filled": plan.runs, "rows": plan.rows}

    settings = SimpleNamespace(
        database_url="postgresql://x",
        flight_signing_key=b"k" * 32,
        data_plane_url="grpc://dp:1",
        path_scratch_staging=tmp_path / "staging",
    )
    monkeypatch.setattr(cli.Settings, "from_env", classmethod(lambda cls: settings))
    monkeypatch.setattr(cli, "open_admin_pool", _open)
    monkeypatch.setattr(cli, "plan_backfill", _plan)
    monkeypatch.setattr(cli, "apply_backfill", _apply)
    return seen


def test_a_dry_run_reports_the_runs_and_fills_nothing(patched, capsys):
    assert main(["backfill", "lake-genome"]) == 0
    out = capsys.readouterr().out
    assert "runs with NULL genome_idx in the lake : 2" in out
    assert "rows they hold                        : 7" in out
    assert "DRY RUN" in out
    assert "apply_args" not in patched and "url" not in patched


def test_execute_fills_from_the_staging_root(patched, capsys, tmp_path):
    assert main(["backfill", "lake-genome", "--execute"]) == 0
    assert "filled 7 row(s) in 2 run(s)" in capsys.readouterr().out
    assert patched["apply_args"] == (tmp_path / "staging", b"k" * 32, "grpc://dp:1")
    assert patched["closed"]


def test_nothing_to_fill_opens_no_database(patched, capsys):
    patched["plan"] = LakeGenomePlan(runs=[])
    assert main(["backfill", "lake-genome", "--execute"]) == 0
    assert "nothing to do" in capsys.readouterr().out
    assert "url" not in patched


@pytest.mark.parametrize(
    "refusal",
    [
        # How the data plane's failed-precondition refusal arrives (pyarrow 23.0.1).
        pa.ArrowInvalid("1 lake assembly_membership row(s) ... no staged subject"),
        flight.FlightServerError("1 lake assembly_membership row(s) ... no staged subject"),
    ],
    ids=["refused", "server-error"],
)
def test_a_refused_fill_exits_non_zero(patched, capsys, refusal):
    patched["fill"] = refusal
    assert main(["backfill", "lake-genome", "--execute"]) == 1
    assert "no staged subject" in capsys.readouterr().err


def test_missing_environment_is_a_precondition_failure(monkeypatch, capsys):
    def _raise(cls):
        raise RuntimeError("DATABASE_URL is not set")

    monkeypatch.setattr(cli.Settings, "from_env", classmethod(_raise))
    assert main(["backfill", "lake-genome"]) == 2
    assert "DATABASE_URL" in capsys.readouterr().err
