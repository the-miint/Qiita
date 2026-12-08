"""`qiita-admin backfill lake-genome`: the handler around the plan and the fill. Both
halves are replaced here, and run against the live data plane in the integration tier;
what is pinned here is what the operator sees, that a
dry run fills nothing, that only the runs Postgres can fill whole are filled, that the
count after the fill is read again, and that a refused fill or a run left NULL makes
the command exit non-zero."""

from types import SimpleNamespace

import pyarrow as pa
import pyarrow.flight as flight
import pytest

from qiita_control_plane.backfill.lake_genome import LakeGenomePlan, UncoveredRun
from qiita_control_plane.cli.admin import backfill_lake_genome as cli
from qiita_control_plane.cli.admin import main

_RUNS = [
    {
        "prep_sample_idx": 1,
        "processing_idx": 10,
        "membership_rows": 3,
        "bin_quality_rows": 1,
        "bin_quality_without_subject": 0,
    },
    {
        "prep_sample_idx": 2,
        "processing_idx": 10,
        "membership_rows": 4,
        "bin_quality_rows": 0,
        "bin_quality_without_subject": 0,
    },
]


@pytest.fixture
def patched(monkeypatch, tmp_path):
    # `plans`: what each plan read answers, in order (the second is the read after
    # the fill).
    seen: dict = {"plans": [LakeGenomePlan(runs=list(_RUNS)), LakeGenomePlan()], "fill": None}

    class _Pool:
        async def close(self):
            seen["closed"] = True

    async def _open(url):
        seen["url"] = url
        return _Pool()

    async def _plan(pool, *, signing_key, data_plane_url):
        seen["plan_args"] = (signing_key, data_plane_url)
        return seen["plans"].pop(0)

    async def _apply(pool, plan, *, staging_root, signing_key, data_plane_url):
        seen["apply_args"] = (staging_root, signing_key, data_plane_url)
        seen["applied_runs"] = plan.covered
        if isinstance(seen["fill"], Exception):
            raise seen["fill"]
        return {
            "filled": plan.covered,
            "membership_rows": sum(r["membership_rows"] for r in plan.covered),
            "bin_quality_rows": sum(r["bin_quality_rows"] for r in plan.covered),
        }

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
    assert "assembly_membership rows            : 7" in out
    assert "bin_quality rows                    : 1" in out
    assert "runs Postgres cannot fill whole       : 0" in out
    assert "DRY RUN" in out
    assert "apply_args" not in patched


def test_execute_fills_and_reads_the_count_again(patched, capsys, tmp_path):
    assert main(["backfill", "lake-genome", "--execute"]) == 0
    out = capsys.readouterr().out
    assert "filled 7 assembly_membership and 1 bin_quality row(s) in 2 run(s)" in out
    assert "runs with NULL genome_idx left in the lake : 0" in out
    assert patched["apply_args"] == (tmp_path / "staging", b"k" * 32, "grpc://dp:1")
    assert patched["closed"]


def test_a_run_postgres_cannot_fill_is_listed_left_out_and_fails_the_command(patched, capsys):
    uncovered = UncoveredRun(2, 10, "1 Postgres assembly_membership row(s) have no genome_idx")
    left = LakeGenomePlan(runs=[_RUNS[1]], uncovered=[uncovered])
    patched["plans"] = [LakeGenomePlan(runs=list(_RUNS), uncovered=[uncovered]), left]

    assert main(["backfill", "lake-genome", "--execute"]) == 1
    captured = capsys.readouterr()
    assert patched["applied_runs"] == [_RUNS[0]]
    assert "runs Postgres cannot fill whole       : 1" in captured.out
    assert "(2, 10): 1 Postgres assembly_membership row(s) have no genome_idx" in captured.out
    after = captured.out.split("runs with NULL genome_idx left in the lake : 1", 1)[1]
    assert "(2, 10): 1 Postgres assembly_membership row(s) have no genome_idx" in after
    assert "keep their NULL rows" in captured.err


def test_every_run_left_out_calls_no_fill(patched, capsys):
    uncovered = UncoveredRun(1, 10, "no stamped row")
    patched["plans"] = [LakeGenomePlan(runs=[_RUNS[0]], uncovered=[uncovered])]
    assert main(["backfill", "lake-genome", "--execute"]) == 1
    assert "apply_args" not in patched
    assert "runs with NULL genome_idx left in the lake : 1" in capsys.readouterr().out


def test_nothing_to_fill(patched, capsys):
    patched["plans"] = [LakeGenomePlan()]
    assert main(["backfill", "lake-genome", "--execute"]) == 0
    assert "nothing to do" in capsys.readouterr().out
    assert "apply_args" not in patched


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
