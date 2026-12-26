"""Unit tests for the client-side feature-table recipe's maps and relabel
(`qiita_control_plane.cli.user.feature_table`) — no DB, no server, no data plane.

Covers the route helpers — patching `httpx.request` for the JSON mints and a fake
Flight client for the genome map stream — what each becomes once staged into DuckDB,
and the relabel driver. The analytic and every refusal the relabel makes
are pinned against real miint in `qiita-common`'s
`tests/analytic/test_behavior_miint.py`; what is specific here is the boundary
between a REST response and a DuckDB relation, where a wrong column type or a lost
row would surface as a confusing bind error two steps later.
"""

import base64
import json

import duckdb
import httpx
import pytest
from qiita_common import analytic as ft
from qiita_common.api_paths import (
    PATH_ASSEMBLY_GENOME_MAP_DOGET,
    PATH_ASSEMBLY_PREFIX,
    PATH_REFERENCE_GENOME_MAP_DOGET,
    PATH_REFERENCE_PREFIX,
    URL_EXPORTED_IDENTIFIER,
)
from qiita_common.models import ReferenceGenomeMapTicketResponse
from qiita_common.testing.flight import DoGetStream

from qiita_control_plane.cli.user import feature_table as ftc
from qiita_control_plane.miint import connect_with_miint

from .conftest import genome_map_table

_ENTRIES = [
    # G400's two contigs: the per-(feature, genome) fan-out the roll-up key must keep.
    # `source` / `source_id` ride the response and are not staged — what a
    # row is NAMED comes from the exported-feature mint, not from this map.
    {"feature_idx": 10, "genome_idx": 100, "source": "refseq", "source_id": "GCF_100"},
    {"feature_idx": 40, "genome_idx": 400, "source": "refseq", "source_id": "GCF_400"},
    {"feature_idx": 41, "genome_idx": 400, "source": "refseq", "source_id": "GCF_400"},
]
# The exported-feature mint's answer for the two genomes above. The accession wins in
# both cases here; `accession`/`accession_published` ride the response so a caller can
# tell a `QF<n>` fallback from an entity that never had an accession.
_FEATURES = [
    {
        "genome_idx": 100,
        "export_feature_id": "GCF_100",
        "accession": "GCF_100",
        "accession_published": True,
    },
    {
        "genome_idx": 400,
        "export_feature_id": "GCF_400",
        "accession": "GCF_400",
        "accession_published": True,
    },
]
_NOTICE = "the data-user notice\n"

_IDENTIFIERS = [
    {"prep_sample_idx": 1, "export_id": "QM1", "biosample_accession": "SAMN1"},
    {"prep_sample_idx": 2, "export_id": "QM2", "biosample_accession": None},
]


def _manifest_stub(files):
    """Stands in for the manifest payload. This module owns the bundle's file behavior —
    arity, refusals, all-or-nothing — and the manifest's CONTENT is asserted where the
    whole recipe runs (`test_feature_table_build_cli.py`). It still has to be a real
    document, so the file written here is the real thing."""
    return {"files": [path.name for path in files]}


def _fake_request(captured, *, status=200, json_body=None, text=""):
    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        request = httpx.Request(method, url)
        if json_body is not None:
            return httpx.Response(status, json=json_body, request=request)
        return httpx.Response(status, text=text, request=request)

    return fake_request


_MAP_TICKET = b"genome-map-ticket"


class _MapFlightClient:
    """Serves one genome map stream."""

    def __init__(self, entries):
        self._table = genome_map_table(entries).select(["feature_idx", "genome_idx"])

    def do_get(self, ticket, *options):
        assert ticket.ticket == _MAP_TICKET
        return DoGetStream(self._table)


def _checksum(entries) -> int:
    return sum(e["feature_idx"] * e["genome_idx"] for e in entries)


def _map_ticket(pair_count: int, pair_checksum: int) -> ReferenceGenomeMapTicketResponse:
    return ReferenceGenomeMapTicketResponse(
        ticket=base64.b64encode(_MAP_TICKET).decode(),
        pair_count=pair_count,
        pair_checksum=str(pair_checksum),
    )


def _stage_map(conn, entries, *, postgres=None, pair_count: int | None = None) -> None:
    """Stage `entries` as the stream, against the count and checksum of `postgres`
    (default: the same pairs), or `pair_count` in place of its count."""
    postgres = entries if postgres is None else postgres
    ftc._stage_genome_map(
        conn,
        _MapFlightClient(entries),
        _map_ticket(len(postgres) if pair_count is None else pair_count, _checksum(postgres)),
        reference_text="reference wol 3",
    )


def test_the_genome_map_ticket_is_minted_on_its_own_route(monkeypatch):
    """The mint's path, which the build tests replace with a fake."""
    captured: dict = {}

    def _call(method, base_url, token, path, **kwargs):
        captured.update(method=method, path=path)
        return {"ticket": "bWFw", "pair_count": 3, "pair_checksum": "12345678901234567890123"}

    monkeypatch.setattr(ftc._common, "call", _call)
    minted = ftc._create_genome_map_ticket("http://cp", "qk_tok", reference_idx=7)
    assert captured == {
        "method": "POST",
        "path": PATH_REFERENCE_PREFIX + PATH_REFERENCE_GENOME_MAP_DOGET.format(reference_idx=7),
    }
    assert (minted.ticket, minted.pair_count, minted.pair_checksum) == (
        "bWFw",
        3,
        "12345678901234567890123",
    )


def test_a_genome_map_short_of_its_pair_count_is_refused():
    """The stream comes from the lake's `feature_genome` mirror; a count other than the
    one Postgres answered is a mirror out of step, refused naming the resync, because a
    map short by a pair rolls that feature up to no genome."""
    with connect_with_miint() as conn:
        with pytest.raises(RuntimeError, match="reference feature-genome-sync --execute"):
            _stage_map(conn, _ENTRIES, pair_count=len(_ENTRIES) + 1)


def test_a_relinked_genome_map_with_the_same_count_is_refused():
    """A relink of a feature to another genome keeps the pair count; the checksum
    moves, so a mirror that missed the relink is refused all the same."""
    relinked = [dict(e) for e in _ENTRIES]
    relinked[0]["genome_idx"] = 400
    with connect_with_miint() as conn:
        with pytest.raises(RuntimeError, match="differs from the reference's 3"):
            _stage_map(conn, _ENTRIES, postgres=relinked)


def test_a_genome_map_matching_count_and_checksum_is_staged():
    with connect_with_miint() as conn:
        _stage_map(conn, _ENTRIES)
        assert conn.execute(f"SELECT count(*) FROM {ft.MAP_TABLE}").fetchone() == (3,)


def test_a_genome_map_whose_checksum_passes_2_63_is_staged():
    """The client's sum is HUGEINT (DuckDB 2.0.0), exact past 2**63 where a DOUBLE sum
    would round, so a large reference's checksum equals Postgres's exact one."""
    large = [
        {"feature_idx": 3_037_000_500, "genome_idx": 3_037_000_500},
        {"feature_idx": 9_007_199_254_740_993, "genome_idx": 3},
    ]
    assert _checksum(large) > 2**63
    with connect_with_miint() as conn:
        _stage_map(conn, large)
        assert conn.execute(f"SELECT count(*) FROM {ft.MAP_TABLE}").fetchone() == (2,)


def test_assembly_genome_tickets_are_minted_on_their_own_route(monkeypatch):
    """The de novo mint's path, which nothing else asserts: the build tests replace
    this function, so a wrong `.format()` key would ship unseen."""
    captured: dict = {}

    def _call(method, base_url, token, path, **kwargs):
        captured.update(method=method, path=path)
        return {"genome_map_ticket": "bWFw", "genome_quality_ticket": "cXVhbGl0eQ=="}

    monkeypatch.setattr(ftc._common, "call", _call)
    tickets = ftc._mint_assembly_genome_tickets(
        "http://cp", "qk_tok", prep_sample_idx=4, processing_idx=11
    )
    assert captured == {
        "method": "POST",
        "path": PATH_ASSEMBLY_PREFIX
        + PATH_ASSEMBLY_GENOME_MAP_DOGET.format(prep_sample_idx=4, processing_idx=11),
    }
    assert (tickets.genome_map_ticket, tickets.genome_quality_ticket) == ("bWFw", "cXVhbGl0eQ==")


def test_mint_exported_identifiers_posts_the_alignment_and_the_cohort(monkeypatch):
    captured: dict = {}
    body = {"alignment_idx": 3, "identifiers": _IDENTIFIERS, "count": 2}
    monkeypatch.setattr(ftc._common.httpx, "request", _fake_request(captured, json_body=body))

    identifiers = ftc._mint_exported_identifiers(
        "http://cp", "qk_tok", alignment_idx=3, prep_sample_idx=[2, 1]
    )
    assert captured["method"] == "POST"
    assert captured["url"] == f"http://cp{URL_EXPORTED_IDENTIFIER}"
    assert captured["json"] == {
        "alignment_idx": 3,
        "prep_sample_idx": [2, 1],
        "include_deprecated": False,
        "include_deprecated_upstream": False,
    }
    assert identifiers == _IDENTIFIERS
    ftc._mint_exported_identifiers(
        "http://cp", "qk_tok", alignment_idx=3, prep_sample_idx=[1], include_deprecated=True
    )
    assert captured["json"]["include_deprecated"] is True


def test_an_invalid_cohort_is_refused_before_the_round_trip(monkeypatch):
    """The cohort's shape and cap are the request model's, shared with the alignment
    mint. Validating the body through it costs nothing and turns a 422 from the far end
    into a local error."""

    def explode(*args, **kwargs):
        raise AssertionError("no request should be issued for an invalid cohort")

    monkeypatch.setattr(ftc._common.httpx, "request", explode)
    with pytest.raises(ValueError):
        ftc._mint_exported_identifiers("http://cp", "qk_tok", alignment_idx=3, prep_sample_idx=[])


def _staged(entries=None, identifiers=None, features=None):
    """Stage all three responses into a miint connection and describe what landed."""
    conn = connect_with_miint()
    _stage_map(conn, _ENTRIES if entries is None else entries)
    ftc._stage_exported_identifiers(conn, _IDENTIFIERS if identifiers is None else identifiers)
    ftc._stage_exported_features(conn, _FEATURES if features is None else features)
    return conn


def _described(conn, relation) -> dict[str, str]:
    return {r[0]: r[1] for r in conn.execute(f"DESCRIBE {relation}").fetchall()}


def test_the_staged_maps_carry_native_integer_keys_and_varchar_handles():
    """miint's functions take NATIVE-INTEGER id columns, and BIOM takes VARCHAR ids.
    The arrow schema is written out rather than inferred so neither depends on what
    the JSON happened to contain."""
    with _staged() as conn:
        assert _described(conn, ft.MAP_TABLE) == {"contig_id": "BIGINT", "genome_id": "BIGINT"}
        assert _described(conn, ft.GENOME_LABEL_TABLE) == {
            "genome_idx": "BIGINT",
            "feature_id": "VARCHAR",
        }
        assert _described(conn, ft.SAMPLE_LABEL_TABLE) == {
            "prep_sample_idx": "BIGINT",
            "sample_id": "VARCHAR",
        }


def test_the_roll_up_key_keeps_the_fan_out_the_label_never_had():
    """Two relations with different cardinalities, now from two different
    responses: the roll-up needs a row per contig, and the mint answers once per
    genome so the label has nothing to collapse."""
    with _staged() as conn:
        pairs = conn.execute(f"SELECT count(*) FROM {ft.MAP_TABLE}").fetchone()[0]
        labels = conn.execute(f"SELECT count(*) FROM {ft.GENOME_LABEL_TABLE}").fetchone()[0]
    assert pairs == 3
    assert labels == 2


def test_an_empty_genome_map_still_stages_typed_relations():
    """A 16S reference has no genome-bearing features, so an empty map is a legitimate
    200. Inferring the arrow types from the rows would give NULL-typed columns here and
    fail the first join with a type error instead of yielding an empty table."""
    with _staged(entries=[], features=[]) as conn:
        assert _described(conn, ft.MAP_TABLE) == {"contig_id": "BIGINT", "genome_id": "BIGINT"}
        assert _described(conn, ft.GENOME_LABEL_TABLE) == {
            "genome_idx": "BIGINT",
            "feature_id": "VARCHAR",
        }
        assert conn.execute(f"SELECT count(*) FROM {ft.GENOME_LABEL_TABLE}").fetchone()[0] == 0


def test_the_staged_sources_do_not_outlive_the_staging():
    """The registered arrow tables are released once the CREATEs have copied them — a
    250 000-pair map is worth not holding twice on a laptop — so their names are gone
    afterwards and only the contract's relations remain."""
    with _staged() as conn:
        for source in (
            ftc._GENOME_MAP_SOURCE,
            ftc._MINT_SOURCE,
            ftc._EXPORTED_FEATURE_SOURCE,
        ):
            with pytest.raises(duckdb.CatalogException):
                conn.execute(f"SELECT count(*) FROM {source}")


def test_a_failed_staging_releases_its_source_too():
    """The release is in a `finally`, so a CREATE that raises does not leave the arrow
    table registered. Provoked by staging twice on one connection: the second attempt
    fails on the relation that already exists, part-way through the loop."""
    with _staged() as conn:
        with pytest.raises(duckdb.CatalogException, match="already exists"):
            _stage_map(conn, _ENTRIES)
        with pytest.raises(duckdb.CatalogException):
            conn.execute(f"SELECT count(*) FROM {ftc._GENOME_MAP_SOURCE}")


def test_the_relabel_driver_writes_the_public_table_and_reports_its_size():
    """The driver's own job: pass the diagnostics row to the check BY NAME, then write
    the cleared relabel. What it refuses is pinned against the analytic; what matters
    here is that a clean run produces the public table and the count a caller reports.
    """
    with _staged() as conn:
        conn.execute(
            f"CREATE TABLE {ft.OGU_OUTPUT_TABLE} AS SELECT * FROM (VALUES "
            f"(1::BIGINT, 100::BIGINT, 1.0::DOUBLE), (2::BIGINT, 400::BIGINT, 2.0::DOUBLE)) "
            f"AS t({', '.join(ft.OUTPUT_COLUMNS)})"
        )
        clearance = ftc._relabel(conn)
        rows = conn.execute(f"SELECT * FROM {ft.LABELED_RELATION} ORDER BY 1").fetchall()

    assert clearance.rows == 2
    assert rows == [("QM1", "GCF_100", 1.0), ("QM2", "GCF_400", 2.0)]


# ---------------------------------------------------------------------------
# The bundle
# ---------------------------------------------------------------------------


def _labeled(conn, rows=(("QM1", "GCF_100", 1.0), ("QM2", "GCF_400", 2.0))) -> None:
    """Stage a relabeled table, as the relabel would leave it."""
    values = ", ".join("(?::VARCHAR, ?::VARCHAR, ?::DOUBLE)" for _ in rows)
    conn.execute(
        f"CREATE TABLE {ft.LABELED_RELATION} AS SELECT * FROM (VALUES {values}) "
        f"AS v({', '.join(ft.LABELED_COLUMNS)})",
        [x for r in rows for x in r],
    )


@pytest.mark.parametrize("fmt", ["parquet", "biom"])
def test_the_bundle_is_the_table_AND_the_identifier_map(fmt, tmp_path):
    """One table, in the format asked for, at exactly the name the caller gave — plus
    the map, because the table alone cannot be joined back to the caller's own records
    (`export_id` is the only sample name it carries). The two formats hold the same
    numbers, so a run writes one of them, never both.
    """
    table = tmp_path / f"gut-study-ogu.{fmt}"
    with connect_with_miint() as conn:
        _labeled(conn)
        written = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=table,
            fmt=fmt,
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )

    assert [p.name for p in written] == [
        f"gut-study-ogu.{fmt}",
        "gut-study-ogu.exported-identifier.json",
        "gut-study-ogu.manifest.json",
        "gut-study-ogu.notice.txt",
    ]
    assert all(p.exists() for p in written)
    assert written[3].read_text(encoding="utf-8") == _NOTICE
    assert not list(tmp_path.glob("*.partial"))


def test_two_runs_can_share_a_directory(tmp_path):
    """What deriving the map's name from the table's buys: the pooled and per-sample
    builds of one cohort live side by side instead of colliding on a fixed name."""
    with connect_with_miint() as conn:
        _labeled(conn)
        first = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "pooled.parquet",
            fmt="parquet",
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )
        second = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "per-sample.parquet",
            fmt="parquet",
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )

    assert sorted(p.name for p in first + second) == [
        "per-sample.exported-identifier.json",
        "per-sample.manifest.json",
        "per-sample.notice.txt",
        "per-sample.parquet",
        "pooled.exported-identifier.json",
        "pooled.manifest.json",
        "pooled.notice.txt",
        "pooled.parquet",
    ]


def test_a_name_that_contradicts_the_format_is_refused(tmp_path):
    """A `.biom` holding Parquet bytes lies about itself to every reader downstream, and
    the name is the caller's — so this is a refusal, not a silent rewrite of their
    extension. A name with no format extension at all is theirs to choose and is left
    alone.
    """
    with connect_with_miint() as conn:
        _labeled(conn)
        with pytest.raises(ValueError, match="named for biom"):
            ftc._write_bundle(
                conn,
                notice=_NOTICE,
                table_path=tmp_path / "t.biom",
                fmt="parquet",
                identifiers=_IDENTIFIERS,
                manifest=_manifest_stub,
                clearances={},
            )
        written = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "no-extension",
            fmt="parquet",
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )
    assert written[0].name == "no-extension"
    assert written[1].name == "no-extension.exported-identifier.json"


def test_the_identifier_map_carries_the_join_key_and_says_not_to_ship_it(tmp_path):
    """The map is the one artifact holding `prep_sample_idx` beside `export_id`, which
    is exactly what makes it useful and what makes publishing it a leak. The warning
    rides the file, not just the terminal: a file outlives its scrollback.
    """
    with connect_with_miint() as conn:
        _labeled(conn)
        _, map_path, *_ = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "t.parquet",
            fmt="parquet",
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )

    payload = json.loads(map_path.read_text())
    assert payload["identifiers"] == _IDENTIFIERS
    assert payload["count"] == len(_IDENTIFIERS)
    assert "prep_sample_idx" in payload["note"]
    assert payload["note"] == ftc.IDENTIFIER_MAP_NOTE


def test_the_written_table_carries_only_public_columns(tmp_path):
    """Read back rather than trusted: this is the file a user publishes."""
    with connect_with_miint() as conn:
        _labeled(conn)
        table_path, *_ = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "t.parquet",
            fmt="parquet",
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )
        described = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{table_path}')").fetchall()
        rows = conn.execute(f"SELECT * FROM read_parquet('{table_path}') ORDER BY 1").fetchall()

    assert [(r[0], r[1]) for r in described] == list(ft.LABELED_SCHEMA.items())
    assert rows == [("QM1", "GCF_100", 1.0), ("QM2", "GCF_400", 2.0)]


def test_a_failure_partway_through_leaves_NEITHER_file(tmp_path):
    """All-or-nothing across the pair. The table is written first, so a map that fails
    to serialize must take the committed table back with it — half a bundle is a table
    nobody can join, published beside a missing map.
    """
    with connect_with_miint() as conn:
        _labeled(conn)
        with pytest.raises(TypeError):
            ftc._write_bundle(
                conn,
                notice=_NOTICE,
                table_path=tmp_path / "t.parquet",
                fmt="parquet",
                # A set is not JSON-serializable, so the map's write raises after the
                # table has already been committed.
                identifiers=[{"prep_sample_idx": {1, 2}, "export_id": "QM1"}],
                manifest=_manifest_stub,
                clearances={},
            )

    assert not list(tmp_path.iterdir())


def test_an_existing_artifact_is_refused_before_anything_is_written(tmp_path):
    """The BIOM writer refuses to overwrite and the Parquet COPY replaces silently, so
    without this check the same second run would fail loudly in one format and quietly
    destroy a published file in the other."""
    table = tmp_path / "t.parquet"
    table.write_text("earlier run")
    with connect_with_miint() as conn:
        _labeled(conn)
        with pytest.raises(FileExistsError, match="t.parquet"):
            ftc._write_bundle(
                conn,
                notice=_NOTICE,
                table_path=table,
                fmt="parquet",
                identifiers=_IDENTIFIERS,
                manifest=_manifest_stub,
                clearances={},
            )

    assert table.read_text() == "earlier run"
    assert not (tmp_path / "t.exported-identifier.json").exists()


def test_a_lone_survivor_is_reported_as_an_unfinished_run(tmp_path):
    """The one shape a kill between the two renames leaves, and on disk it is
    indistinguishable from a finished run — so the refusal says which it is rather than
    let a user delete the wrong thing."""
    (tmp_path / "t.exported-identifier.json").write_text("{}")
    with connect_with_miint() as conn:
        _labeled(conn)
        with pytest.raises(FileExistsError, match="did not finish"):
            ftc._write_bundle(
                conn,
                notice=_NOTICE,
                table_path=tmp_path / "t.parquet",
                fmt="parquet",
                identifiers=_IDENTIFIERS,
                manifest=_manifest_stub,
                clearances={},
            )


def test_a_stale_partial_does_not_block_a_retry(tmp_path):
    """A killed run can leave a `.partial` behind, and the BIOM writer refuses to
    overwrite ANY existing target — including that one. Clearing our own partials first
    is what keeps the error a user sees about their own files, not ours.
    """
    (tmp_path / "t.biom.partial").write_text("interrupted")
    with connect_with_miint() as conn:
        _labeled(conn)
        written = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "t.biom",
            fmt="biom",
            identifiers=_IDENTIFIERS,
            manifest=_manifest_stub,
            clearances={},
        )
        assert conn.execute(f"SELECT count(*) FROM read_biom('{written[0]}')").fetchone()[0] == 2

    assert not list(tmp_path.glob("*.partial"))


def test_a_missing_output_directory_is_named(tmp_path):
    """Rather than left to the writers: DuckDB's Parquet COPY and HDF5 report this
    differently, and one of them badly."""
    with connect_with_miint() as conn:
        _labeled(conn)
        with pytest.raises(FileNotFoundError, match="no such directory"):
            ftc._write_bundle(
                conn,
                notice=_NOTICE,
                table_path=tmp_path / "nope" / "t.parquet",
                fmt="parquet",
                identifiers=_IDENTIFIERS,
                manifest=_manifest_stub,
                clearances={},
            )


def test_an_unsupported_format_is_refused(tmp_path):
    with connect_with_miint() as conn:
        _labeled(conn)
        with pytest.raises(ValueError, match="tsv"):
            ftc._write_bundle(
                conn,
                notice=_NOTICE,
                table_path=tmp_path / "t.tsv",
                fmt="tsv",
                identifiers=_IDENTIFIERS,
                manifest=_manifest_stub,
                clearances={},
            )


def test_parquet_is_the_default_format():
    """Both formats carry the same numbers, so the default is about who reads the file
    next: Parquet is what the rest of this system and every dataframe tool read."""
    assert ftc.DEFAULT_TABLE_FORMAT == "parquet"
    assert ftc.DEFAULT_TABLE_FORMAT in ftc.TABLE_FORMATS


def test_only_the_companions_asked_for_are_part_of_the_bundle(tmp_path):
    """The flags decide the bundle's shape before anything is computed, which is what lets
    the handler refuse an occupied name without streaming a reference first."""
    table = tmp_path / "t.parquet"
    assert [p.name for p in ftc._bundle_targets(table, "parquet")] == [
        "t.parquet",
        "t.exported-identifier.json",
        "t.manifest.json",
        "t.notice.txt",
    ]
    both = ftc._requested_companions(taxonomy=True, tree=True)
    assert [p.name for p in ftc._bundle_targets(table, "parquet", companions=both)] == [
        "t.parquet",
        "t.exported-identifier.json",
        "t.manifest.json",
        "t.notice.txt",
        "t.taxonomy.parquet",
        "t.tree.parquet",
    ]
    tree_only = ftc._requested_companions(taxonomy=False, tree=True)
    assert [c.name for c in tree_only] == ["tree"]


def test_an_occupied_companion_path_is_refused_like_any_other_bundle_member(tmp_path):
    """A companion is not a nice-to-have that can be skipped: the bundle is all of its
    files, so an existing sidecar refuses the run rather than being quietly replaced."""
    (tmp_path / "t.tree.parquet").write_text("an earlier run")
    with pytest.raises(FileExistsError, match="t.tree.parquet"):
        ftc._bundle_targets(
            tmp_path / "t.parquet",
            "parquet",
            companions=ftc._requested_companions(taxonomy=False, tree=True),
        )


def test_the_notes_a_user_reads_are_written_as_written(tmp_path):
    """Both JSON members lead with a note meant to be read by whoever opens the file, and
    `json.dump` escapes non-ASCII by default — so the dashes in those sentences would
    arrive as `\\u2014`. Asserted on the BYTES, since that is where the escaping happens."""
    with connect_with_miint() as conn:
        _labeled(conn)
        table, map_path, manifest_path, _notice_path = ftc._write_bundle(
            conn,
            notice=_NOTICE,
            table_path=tmp_path / "t.parquet",
            fmt="parquet",
            identifiers=_IDENTIFIERS,
            manifest=lambda files: {"note": "an em dash — like this"},
            clearances={},
        )

    for path in (map_path, manifest_path):
        text = path.read_text(encoding="utf-8")
        assert "\\u" not in text
        assert "—" in text
    assert table.exists()
