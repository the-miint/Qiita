"""DB tests for the persist-ena-run-outcomes library primitive."""

import json
import re
import secrets

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.models import FailureType
from qiita_common.models.ena_import import DownloadSource, IntegrityCheck

from qiita_control_plane.actions.library import persist_ena_run_outcomes
from qiita_control_plane.repositories.sequence_range import mint_sequence_range
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    delete_principal,
    teardown_entity_graph,
)

pytestmark = pytest.mark.db

_TICKET = 7_000_001
_OTHER_TICKET = 7_000_002


@pytest_asyncio.fixture
async def pools(postgres_pool):
    """Two pools of two runs each. Yields `(pool, members, pool_idxs)`, where
    `members[p]` lists pool p's `(prep_sample_idx, run_accession)` pairs."""
    owner = await seed_user_principal(postgres_pool, prefix="perO-test", suffix="owner")
    biosample_idxs, prep_sample_idxs, run_idxs, pool_idxs = [], [], [], []
    members: list[list[tuple[int, str]]] = []
    for _ in range(2):
        run_idx = pool_idx = None
        pool_members = []
        for _ in range(2):
            biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
                postgres_pool, owner_idx=owner
            )
            run_idx, pool_idx, ss_idx = await seed_sequenced_sample_subtype(
                postgres_pool,
                prep_sample_idx=prep_sample_idx,
                owner_idx=owner,
                sequenced_pool_item_id=f"item-{secrets.token_hex(4)}",
                sequencing_run_idx=run_idx,
                sequenced_pool_idx=pool_idx,
            )
            accession = f"ERR{secrets.token_hex(5)}"
            await postgres_pool.execute(
                "UPDATE qiita.sequenced_sample SET ena_run_accession = $2 WHERE idx = $1",
                ss_idx,
                accession,
            )
            biosample_idxs.append(biosample_idx)
            prep_sample_idxs.append(prep_sample_idx)
            pool_members.append((prep_sample_idx, accession))
        run_idxs.append(run_idx)
        pool_idxs.append(pool_idx)
        members.append(pool_members)

    yield postgres_pool, members, pool_idxs

    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=biosample_idxs,
        prep_sample_idxs=prep_sample_idxs,
    )
    for pool_idx in pool_idxs:
        await delete_idxs(postgres_pool, "sequenced_pool", pool_idx)
    for run_idx in run_idxs:
        await delete_idxs(postgres_pool, "sequencing_run", run_idx)
    await delete_principal(postgres_pool, [owner])


def _outcomes_file(tmp_path, entries: list[tuple[int, str, str]]):
    path = tmp_path / "run_outcomes.json"
    path.write_text(
        json.dumps(
            [
                {
                    "prep_sample_idx": psi,
                    "ena_run_accession": acc,
                    "failure_reason": reason,
                    "failure_type": FailureType.PERMANENT.value,
                }
                for psi, acc, reason in entries
            ]
        )
    )
    return path


async def _failure(pool, prep_sample_idx):
    row = await pool.fetchrow(
        "SELECT download_failure_reason, download_failure_type"
        " FROM qiita.sequenced_sample WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )
    return row["download_failure_reason"], row["download_failure_type"]


async def test_records_reason_and_failure_type_on_each_listed_run(pools, tmp_path):
    pool, members, pool_idxs = pools
    (bad_psi, bad_acc), (ok_psi, _) = members[0]
    path = _outcomes_file(tmp_path, [(bad_psi, bad_acc, "no sequence data found")])

    await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _failure(pool, bad_psi) == ("no sequence data found", FailureType.PERMANENT)
    assert await _failure(pool, ok_psi) == (None, None)


async def test_empty_list_writes_nothing(pools, tmp_path):
    pool, members, pool_idxs = pools
    path = _outcomes_file(tmp_path, [])

    await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    for psi, _ in members[0]:
        assert await _failure(pool, psi) == (None, None)


async def test_run_outside_the_pool_fails_loud_and_writes_nothing(pools, tmp_path):
    pool, members, pool_idxs = pools
    (own_psi, own_acc), _ = members[0]
    stranger_psi, stranger_acc = members[1][0]
    path = _outcomes_file(
        tmp_path, [(own_psi, own_acc, "boom"), (stranger_psi, stranger_acc, "boom")]
    )

    with pytest.raises(RuntimeError, match=str(stranger_psi)):
        await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _failure(pool, own_psi) == (None, None)
    assert await _failure(pool, stranger_psi) == (None, None)


async def test_accession_that_does_not_match_the_prep_sample_fails_loud(pools, tmp_path):
    pool, members, pool_idxs = pools
    (psi, _), (_, other_acc) = members[0]
    path = _outcomes_file(tmp_path, [(psi, other_acc, "boom")])

    with pytest.raises(RuntimeError, match=other_acc):
        await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _failure(pool, psi) == (None, None)


async def test_missing_outcomes_file_fails_loud(pools, tmp_path):
    pool, _, pool_idxs = pools
    with pytest.raises(FileNotFoundError):
        await persist_ena_run_outcomes(
            pool, pool_idxs[0], tmp_path / "absent.json", work_ticket_idx=_TICKET
        )


async def _mint(pool, prep_sample_idx, minted_by):
    principal_idx = await pool.fetchval("SELECT idx FROM qiita.principal LIMIT 1")
    await mint_sequence_range(
        pool,
        prep_sample_idx=prep_sample_idx,
        count=5,
        principal_idx=principal_idx,
        work_ticket_idx=minted_by,
    )


async def _has_range(pool, prep_sample_idx) -> bool:
    return await pool.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.sequence_range WHERE prep_sample_idx = $1)",
        prep_sample_idx,
    )


async def test_releases_the_range_of_a_failed_run_its_ticket_minted(pools, tmp_path):
    """A range minted before the fetch failed would otherwise read as registered reads."""
    pool, members, pool_idxs = pools
    (bad_psi, bad_acc), (ok_psi, _) = members[0]
    await _mint(pool, bad_psi, _TICKET)
    await _mint(pool, ok_psi, _TICKET)
    path = _outcomes_file(tmp_path, [(bad_psi, bad_acc, "boom")])

    await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert not await _has_range(pool, bad_psi)
    assert await _has_range(pool, ok_psi)


async def test_keeps_the_range_of_a_failed_run_another_ticket_minted(pools, tmp_path):
    pool, members, pool_idxs = pools
    (bad_psi, bad_acc), _ = members[0]
    await _mint(pool, bad_psi, _OTHER_TICKET)
    path = _outcomes_file(tmp_path, [(bad_psi, bad_acc, "boom")])

    await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _has_range(pool, bad_psi)


@pytest.mark.parametrize(
    ("column", "value"),
    [("download_failure_reason", "x"), ("download_failure_type", FailureType.PERMANENT.value)],
)
async def test_check_rejects_a_row_with_only_one_failure_column(pools, column, value):
    pool, members, _ = pools
    psi, _ = members[0][0]
    with pytest.raises(asyncpg.CheckViolationError, match="sequenced_sample_download_failure_pair"):
        await pool.execute(
            f"UPDATE qiita.sequenced_sample SET {column} = $2 WHERE prep_sample_idx = $1",
            psi,
            value,
        )


def _stored_entry(psi, acc, source="sra", check="portal_counts") -> dict:
    return {
        "prep_sample_idx": psi,
        "ena_run_accession": acc,
        "reads_source": source,
        "download_integrity_check": check,
    }


async def _source(pool, prep_sample_idx):
    row = await pool.fetchrow(
        "SELECT reads_source, download_integrity_check"
        " FROM qiita.sequenced_sample WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )
    return row["reads_source"], row["download_integrity_check"]


async def test_records_the_source_and_check_of_each_stored_run(pools, tmp_path):
    """A stored run's source lands on its sequenced_sample beside a failed sibling's
    failure, each on its own row and neither on the other's."""
    pool, members, pool_idxs = pools
    (sra_psi, sra_acc), (bad_psi, bad_acc) = members[0]
    path = tmp_path / "run_outcomes.json"
    failed = {
        "prep_sample_idx": bad_psi,
        "ena_run_accession": bad_acc,
        "failure_reason": "no source supplied it",
        "failure_type": FailureType.PERMANENT.value,
    }
    path.write_text(json.dumps([_stored_entry(sra_psi, sra_acc), failed]))

    await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _source(pool, sra_psi) == ("sra", "portal_counts")
    assert await _failure(pool, sra_psi) == (None, None)
    assert await _source(pool, bad_psi) == (None, None)
    assert await _failure(pool, bad_psi) == ("no source supplied it", FailureType.PERMANENT)


async def test_a_stored_run_keeps_its_range(pools, tmp_path):
    """Only a failed run's range is released: a stored run's range is its reads."""
    pool, members, pool_idxs = pools
    (psi, acc), _ = members[0]
    await _mint(pool, psi, _TICKET)
    path = tmp_path / "run_outcomes.json"
    path.write_text(json.dumps([_stored_entry(psi, acc, "ena", "fastq_md5")]))

    await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _has_range(pool, psi)
    assert await _source(pool, psi) == ("ena", "fastq_md5")


async def test_a_stored_run_outside_the_pool_fails_loud_and_writes_nothing(pools, tmp_path):
    pool, members, pool_idxs = pools
    (own_psi, own_acc), _ = members[0]
    stranger_psi, stranger_acc = members[1][0]
    path = tmp_path / "run_outcomes.json"
    path.write_text(
        json.dumps([_stored_entry(own_psi, own_acc), _stored_entry(stranger_psi, stranger_acc)])
    )

    with pytest.raises(RuntimeError, match=str(stranger_psi)):
        await persist_ena_run_outcomes(pool, pool_idxs[0], path, work_ticket_idx=_TICKET)

    assert await _source(pool, own_psi) == (None, None)
    assert await _source(pool, stranger_psi) == (None, None)


@pytest.mark.parametrize(
    ("column", "value"),
    [("reads_source", "sra"), ("download_integrity_check", "portal_counts")],
)
async def test_check_rejects_a_row_with_only_one_source_column(pools, column, value):
    pool, members, _ = pools
    psi, _ = members[0][0]
    with pytest.raises(asyncpg.CheckViolationError, match="sequenced_sample_reads_source_pair"):
        await pool.execute(
            f"UPDATE qiita.sequenced_sample SET {column} = $2 WHERE prep_sample_idx = $1",
            psi,
            value,
        )


@pytest.mark.parametrize(
    ("source", "check"),
    [
        ("ena", "portal_counts"),
        ("ena", "sra_checksums"),
        ("sra", "fastq_md5"),
        ("sra", "fastq_md5_skipped"),
    ],
)
async def test_check_rejects_a_check_from_the_other_source(pools, source, check):
    """Each check belongs to one source (`IntegrityCheck`): a row claiming ENA's reads
    passed SRA's check, or the reverse, says something no download did."""
    pool, members, _ = pools
    psi, _ = members[0][0]
    with pytest.raises(asyncpg.CheckViolationError, match="sequenced_sample_reads_source_pair"):
        await pool.execute(
            "UPDATE qiita.sequenced_sample"
            " SET reads_source = $2, download_integrity_check = $3 WHERE prep_sample_idx = $1",
            psi,
            source,
            check,
        )


@pytest.mark.parametrize(
    ("source", "check"),
    [
        ("ena", "fastq_md5"),
        ("ena", "fastq_md5_skipped"),
        ("sra", "portal_counts"),
        ("sra", "sra_checksums"),
    ],
)
async def test_check_accepts_each_source_with_its_own_check(pools, source, check):
    pool, members, _ = pools
    psi, _ = members[0][0]
    await pool.execute(
        "UPDATE qiita.sequenced_sample"
        " SET reads_source = $2, download_integrity_check = $3 WHERE prep_sample_idx = $1",
        psi,
        source,
        check,
    )
    assert await _source(pool, psi) == (source, check)


@pytest.mark.parametrize(
    ("conname", "enum"),
    [
        ("sequenced_sample_reads_source_check", DownloadSource),
        ("sequenced_sample_download_integrity_check_check", IntegrityCheck),
    ],
)
async def test_strenum_matches_check_list(postgres_pool, conname, enum):
    """The TEXT/CHECK columns and their StrEnum twins name the same values."""
    definition = await postgres_pool.fetchval(
        "SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c"
        "  JOIN pg_class t ON t.oid = c.conrelid"
        "  JOIN pg_namespace n ON n.oid = t.relnamespace"
        " WHERE c.conname = $1 AND n.nspname = 'qiita' AND t.relname = 'sequenced_sample'",
        conname,
    )
    assert set(re.findall(r"'([a-z_0-9]+)'", definition)) == {e.value for e in enum}
