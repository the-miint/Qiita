"""`qiita-admin backfill assembly-genome`'s report: the rows it skips because their
sequenced_sample is ENA-flagged are counted and their runs named, and the
"nothing to do" line is printed only when no row lacks a genome_idx."""

import pytest

from qiita_control_plane.backfill.assembly_genome import BackfillPlan, SkippedRun
from qiita_control_plane.cli import admin
from qiita_control_plane.cli.admin import main


@pytest.fixture
def plan(monkeypatch):
    holder = {}

    async def _backfill(database_url, *, execute):
        return holder["plan"], 0

    monkeypatch.setenv("DATABASE_URL", "postgresql://unused")
    monkeypatch.setattr(admin, "_backfill_assembly_genome", _backfill)
    return holder


def test_skipped_flagged_runs_are_counted_and_named(plan, capsys):
    plan["plan"] = BackfillPlan(
        already_stamped_rows=5, skipped_flagged=[SkippedRun(7, 70, 3), SkippedRun(8, 80, 2)]
    )
    assert main(["backfill", "assembly-genome"]) == 0
    out = capsys.readouterr().out
    assert "rows skipped, ENA-flagged : 5" in out
    assert "(7, 70): 3 row(s)" in out
    assert "(8, 80): 2 row(s)" in out
    assert "every assembly_membership row carries a genome_idx" not in out
    assert "belongs to an ENA-flagged sequenced_sample" in out


def test_nothing_to_do_when_every_row_is_stamped(plan, capsys):
    plan["plan"] = BackfillPlan(already_stamped_rows=5)
    assert main(["backfill", "assembly-genome"]) == 0
    out = capsys.readouterr().out
    assert "rows skipped, ENA-flagged : 0" in out
    assert "every assembly_membership row carries a genome_idx" in out


def test_named_runs_are_bounded(plan, capsys):
    named = admin._SKIPPED_FLAGGED_RUNS_NAMED
    plan["plan"] = BackfillPlan(skipped_flagged=[SkippedRun(i, i, 1) for i in range(named + 2)])
    assert main(["backfill", "assembly-genome"]) == 0
    out = capsys.readouterr().out
    assert f"({named - 1}, {named - 1}): 1 row(s)" in out
    assert f"({named}, {named})" not in out
    assert "… and 2 more run(s)" in out
