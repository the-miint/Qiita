"""The `qiita feature-table build` handler, driven end to end with the two REST maps
and both Flight streams faked — real miint, real analytic, real writers.

The pieces this wires are pinned elsewhere: the analytic against real miint in
`qiita-common`'s `tests/analytic/test_behavior_miint.py`, the maps / relabel / bundle in
`tests/cli/test_feature_table_cli.py`, the BIOM writer's own behaviors in
`tests/test_biom_writer_contract.py`. **What is only testable here is the wiring**:
which columns ride the ticket, which scope reaches the survivor set, whether the
lengths stream is opened at all, and that every refusal the recipe can make comes
out as a message and a non-zero exit rather than a traceback or a half-written file.

The fakes stop exactly at the two boundaries a client cannot reach in a unit test —
HTTP and Flight. Everything past them is the real thing, so the table asserted at
the bottom is the file a user would publish.
"""

from __future__ import annotations

import argparse
import base64
import json

import httpx
import pyarrow as pa
import pytest
from qiita_common import analytic as ft
from qiita_common.hashing import canonical_params_hash
from qiita_common.models import (
    AS_OF_SCOPE,
    INCLUDE_DEPRECATED_FLAG,
    INCLUDE_DEPRECATED_UPSTREAM_FLAG,
    AssemblyPlacementTicketResponse,
    DefinitionGroupResolveResponse,
    DefinitionKind,
    ReferenceGenomeMapTicketResponse,
    deprecated_read_refusal,
)
from qiita_common.placement_constants import DEFAULT_CAP_FRACTION

from qiita_control_plane.cli.user import feature_table as ftc
from qiita_control_plane.cli.user._helpers import _UNSET
from qiita_control_plane.miint import connect_with_miint

from .conftest import fake_assembly_genome_reads, genome_map_table

# One 1000 bp genome fully covered in sample 1, and one 10 000 bp genome each sample
# covers 0.6% of — extending halves, so 1.2% pooled. At a 1% threshold that genome
# survives pooled and fails per-sample, which is the only asymmetry the two scopes
# have (pooling unions intervals, so pooled breadth is never the smaller one).
_MAP_ENTRIES = [
    {"feature_idx": 10, "genome_idx": 100, "source": "refseq", "source_id": "GCF_100"},
    {"feature_idx": 20, "genome_idx": 200, "source": "refseq", "source_id": "GCF_200"},
]
_LENGTHS = [(10, 1000), (20, 10000)]

# (prep_sample_idx, sequence_idx, feature_idx, flags, position, stop_position, cigar)
_ALIGNMENT = [
    (1, 1, 10, 0, 0, 500, "500="),
    (1, 2, 20, 0, 0, 60, "30=30X"),  # identity 0.5 — the row a gate at 0.9 drops
    (2, 3, 20, 0, 60, 120, "60="),
]
_IDENTIFIERS = [
    {"prep_sample_idx": 1, "export_id": "QM1", "biosample_accession": "SAMN1"},
    {"prep_sample_idx": 2, "export_id": "QM2", "biosample_accession": None},
]
_PARAMS = {"reference_idx": 9, "aligner": "minimap2", "mask_idx": 2, "shard_ids": [0]}
_ALIGNMENTS_BODY = {
    "alignments": [
        {
            "alignment_idx": 3,
            "params": _PARAMS,
            # The real digest: the build verifies it before reading anything off
            # `params`, so a placeholder here would refuse every test in this module.
            "params_hash": canonical_params_hash(_PARAMS).hex(),
            "samples_completed": 2,
            "samples_total": 2,
        }
    ]
}

_ALIGNMENT_TICKET = b"alignment-ticket"
_LENGTHS_TICKET = b"lengths-ticket"
_TAXONOMY_TICKET = b"taxonomy-ticket"
_PHYLOGENY_TICKET = b"phylogeny-ticket"
_GENOME_MAP_TICKET = b"genome-map-ticket"

# `((c10:0.2,c30:0.5)inner:0.1,c20:0.3);` in the lake's shape, node indices and all, as
# `read_newick` assigns them at ingest. Written out rather than parsed so the fixture does
# not depend on that indexing — and shaped so shearing it does real work: feature 30 has no
# genome in the map, so its tip is unpublished and drops, leaving `inner` with one child.
# The collapse must then hand c10 a branch of 0.2 + 0.1.
#
# (node_index, name, branch_length, parent_index, is_tip, feature_idx)
_PHYLOGENY = [
    (0, "c10", 0.2, 2, True, 10),
    (1, "c30", 0.5, 2, True, 30),
    (2, "inner", 0.1, 4, False, None),
    (3, "c20", 0.3, 4, True, 20),
    (4, "", None, None, False, None),
]

# The reference's per-feature taxonomy as the data plane streams it. Feature 10 (G100)
# is classified to genus; feature 20 (G200) has a row with every rank NULL, which is how
# ingest records an unclassified feature — a MISSING row is what an exclusion produces.
_TAXONOMY = [
    (
        10,
        "Bacteria",
        "Bacillota",
        "Bacilli",
        "Lactobacillales",
        "Listeriaceae",
        "Listeria",
        "",
        None,
    ),
    (20, None, None, None, None, None, None, None, None),
]

_ALIGNMENT_TYPES = {
    "prep_sample_idx": pa.int64(),
    "sequence_idx": pa.int64(),
    "feature_idx": pa.int64(),
    "flags": pa.uint16(),
    "position": pa.int64(),
    "stop_position": pa.int64(),
    "cigar": pa.string(),
    "mate_position": pa.int64(),
}


def _alignment_reader(columns: list[str], rows: list[tuple]) -> pa.RecordBatchReader:
    """The alignment slice as the data plane would stream it: **exactly the projected
    columns**, in the ticket's order. A wider stream would hide the projection drift
    the signed column list exists to prevent, so the fake honors it."""
    padded = [tuple(r) + (None,) * (8 - len(r)) for r in rows]
    named = dict(zip(_ALIGNMENT_TYPES, zip(*padded, strict=True), strict=True))
    table = pa.table(
        {name: pa.array(list(named[name]), _ALIGNMENT_TYPES[name]) for name in columns}
    )
    return table.to_reader()


def _lengths_reader_rows(rows: list[tuple[int, int]]) -> pa.RecordBatchReader:
    """`reference_sequences` / `assembled_sequence` as their tickets stream them —
    `sequence_hash` rides along unused on both, which is what the analytic's
    projection has to tolerate. One reader for the two because the two surfaces have
    the same shape; only their scope differs, and that is the ticket's business."""
    return pa.table(
        {
            "feature_idx": pa.array([f for f, _ in rows], pa.int64()),
            "sequence_hash": pa.array([None] * len(rows), pa.string()),
            "sequence_length_bp": pa.array([n for _, n in rows], pa.int64()),
        }
    ).to_reader()


def _lengths_reader() -> pa.RecordBatchReader:
    """The whole reference's lengths — the default every reference-only test uses."""
    return _lengths_reader_rows(_LENGTHS)


def _taxonomy_reader(rows) -> pa.RecordBatchReader:
    """`reference_taxonomy_visible` as the whole-reference ticket streams it —
    `reference_idx` and `ncbi_taxon_id` ride along and the analytic's projection drops
    them, which is what makes the sidecar's column list ours rather than the lake's."""
    ranks = ("domain", "phylum", "class", "order", "family", "genus", "species", "strain")
    columns = {
        "reference_idx": pa.array([9] * len(rows), pa.int64()),
        "feature_idx": pa.array([r[0] for r in rows], pa.int64()),
    }
    for i, rank in enumerate(ranks, start=1):
        columns[rank] = pa.array([r[i] for r in rows], pa.string())
    columns["ncbi_taxon_id"] = pa.array([None] * len(rows), pa.int64())
    return pa.table(columns).to_reader()


def _phylogeny_reader(rows, *, numbered: bool = False) -> pa.RecordBatchReader:
    """`reference_phylogeny` as the whole-reference ticket streams it. `reference_idx` and
    `edge_id` ride along — the first is dropped by our projection, the second is carried
    into the published tree because it is the handle back to the reference's placements."""
    return pa.table(
        {
            "reference_idx": pa.array([9] * len(rows), pa.int64()),
            "node_index": pa.array([r[0] for r in rows], pa.int64()),
            "name": pa.array([r[1] for r in rows], pa.string()),
            "branch_length": pa.array([r[2] for r in rows], pa.float64()),
            "edge_id": pa.array([r[0] if numbered else None for r in rows], pa.int64()),
            "parent_index": pa.array([r[3] for r in rows], pa.int64()),
            "is_tip": pa.array([r[4] for r in rows], pa.bool_()),
            "feature_idx": pa.array([r[5] for r in rows], pa.int64()),
        }
    ).to_reader()


class _FakeStream:
    def __init__(self, reader):
        self._reader = reader

    def to_reader(self):
        return self._reader


class _FakeFlightClient:
    """Routes each DoGet by the ticket bytes it was signed for, so a handler that
    streamed the lengths ticket where the alignment belongs fails here rather than
    producing a confusing bind error."""

    instances: list[_FakeFlightClient] = []

    def __init__(self, url, readers):
        self.url = url
        self._readers = readers
        self.tickets: list[bytes] = []
        self.closed = False
        _FakeFlightClient.instances.append(self)

    def do_get(self, ticket, *options):
        self.tickets.append(ticket.ticket)
        return _FakeStream(self._readers[ticket.ticket]())

    def do_action(self, action, *options):
        """The `count_doget` the stream is checked against: the rows the DoGet of
        the same ticket serves."""
        import pyarrow.flight as flight  # noqa: PLC0415

        assert action.type == "count_doget"
        factory = self._readers[action.body.to_pybytes()]
        counter = getattr(factory, "count", None)
        rows = counter() if counter is not None else factory().read_all().num_rows
        return [flight.Result(json.dumps({"count": rows}).encode())]

    def close(self):
        self.closed = True

    # `flight.FlightClient` is itself a context manager and the handler uses it as one,
    # so the fake has to be too — otherwise the test would pass against a handler that
    # leaked the real client.
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


def _namespace(tmp_path, **overrides) -> argparse.Namespace:
    fields = {
        "base_url": "http://cp",
        "data_plane_url": "grpc://dp:50051",
        # Lists, as the repeatable flags parse: one pool unless a test names more.
        "sequencing_run_idx": [4],
        "sequenced_pool_idx": [5],
        "alignment_idx": 3,
        # Reference-only by default: the combined arm is opt-in, and every existing
        # test here is about the analytic the reference arm alone produces.
        "denovo_alignment_idx": None,
        "min_completeness": None,
        "max_contamination": None,
        "prep_sample_idx": None,
        "coverage_scope": ft.CoverageScope.POOLED.value,
        "coverage_threshold": 0.01,
        "min_identity": None,
        "min_query_coverage": None,
        "unpaired_gate": False,
        "circular_gate": False,
        "circular_min_coverage": _UNSET,
        "circular_min_identity": _UNSET,
        "format": ftc.DEFAULT_TABLE_FORMAT,
        "taxonomy": False,
        "tree": False,
        "placement_cap_fraction": None,
        "tree_without_denovo_placement": False,
        "include_deprecated": False,
        "include_deprecated_upstream": False,
        "as_of_event": None,
        "output": tmp_path / "table.parquet",
    }
    return argparse.Namespace(**(fields | overrides))


_UNRESOLVED = {
    "mask_idx": None,
    "reason": None,
    "work_ticket_idx": None,
    "upstream_kind": None,
    "upstream_definition_idx": None,
}


# The decisions block every fake resolve answers with.
DECISIONS = {
    "decision_set": "sha256:" + "6" * 64,
    "newest_event_at": None,
    "as_of": False,
    "as_of_scope": AS_OF_SCOPE,
    "equivalences_used": 0,
    "equivalences_used_set": "sha256:" + "7" * 64,
}


def _fake_resolve(rec, *, members=None, groups=None, unprocessed=None):
    """Stands in for POST /definition-group/resolve, keyed `(kind, definition_idx)`.

    By default every requested sample is processed under the definition named and the
    group is that definition alone — the state of a deploy with no output-equivalence
    verdicts, which is what every single-part test here runs under. `members` moves a
    sample to another member, `unprocessed` gives it another state (a partial
    `SampleResolution`), and `groups` sets the `group` answered. Every call is recorded
    in `resolve_calls`."""
    members, groups, unprocessed = members or {}, groups or {}, unprocessed or {}
    rec["resolve_calls"] = []

    def resolve(
        base_url,
        token,
        *,
        kind,
        definition_idx,
        prep_sample_idx,
        as_of_event=None,
        include_deprecated=False,
        include_deprecated_upstream=False,
    ):
        rec.setdefault("resolve_upstream", []).append((definition_idx, include_deprecated_upstream))
        rec.setdefault("resolve_flags", []).append(
            (definition_idx, include_deprecated, include_deprecated_upstream)
        )
        key = (DefinitionKind(kind).value, definition_idx)
        rec["resolve_calls"].append((*key, list(prep_sample_idx)))
        rec.setdefault("resolve_as_of", []).append(as_of_event)
        samples = []
        for sample in sorted(set(prep_sample_idx)):
            base = {**_UNRESOLVED, "prep_sample_idx": sample, "definition_kind": key[0]}
            if sample in unprocessed.get(key, {}):
                samples.append(base | unprocessed[key][sample])
            else:
                member = members.get(key, {}).get(sample, definition_idx)
                samples.append(base | {"state": "processed", "definition_idx": member})
        return DefinitionGroupResolveResponse.model_validate(
            {
                "definition_kind": key[0],
                "definition_idx": definition_idx,
                "group": groups.get(key, [definition_idx]),
                "samples": samples,
                "decisions": {**DECISIONS, "as_of": as_of_event is not None},
            }
        )

    return resolve


def _patched(
    monkeypatch,
    *,
    alignment=None,
    map_entries=None,
    cohort=None,
    feature_handles=None,
    taxonomy_rows=None,
    phylogeny_rows=None,
    blocked_features=(),
    resolve=None,
):
    """Patch the REST seams, both ticket mints, and the Flight client; return the
    recorder every assertion below reads. A test that wants a seam to RAISE re-patches
    it itself afterwards, rather than this growing a parameter per failure mode.

    `resolve` is `_fake_resolve`'s keyword arguments."""
    rec: dict = {"lengths_minted": 0, "taxonomy_minted": 0, "phylogeny_minted": 0}
    monkeypatch.setattr(ftc, "_resolve_definition_group", _fake_resolve(rec, **(resolve or {})))
    _FakeFlightClient.instances = []

    monkeypatch.setattr(ftc._common, "read_token", lambda *a, **k: "qk_tok")

    def _alignments(*args, **kwargs):
        rec["alignments_fetched"] = True
        return _ALIGNMENTS_BODY

    monkeypatch.setattr(ftc, "_fetch_pool_alignments", _alignments)
    # An ACTIVE assembly run: every test here is about a run the caller may use, and
    # `_refuse_deprecated_denovo_run` turning a deprecated one away is its own test.
    monkeypatch.setattr(
        ftc,
        "_fetch_processing",
        lambda *a, **k: {"status": "active", "superseded_by": None},
    )
    monkeypatch.setattr(
        ftc,
        "_fetch_alignment_cohort",
        lambda *a, **k: (
            rec.setdefault("listing_as_of", []).append(k.get("as_of_event"))
            or {"prep_sample_idx": [1, 2] if cohort is None else cohort}
        ),
    )
    the_map = genome_map_table(_MAP_ENTRIES if map_entries is None else map_entries)
    monkeypatch.setattr(
        ftc,
        "_create_genome_map_ticket",
        lambda *a, **k: ReferenceGenomeMapTicketResponse(
            ticket=base64.b64encode(_GENOME_MAP_TICKET).decode(),
            pair_count=the_map.num_rows,
            pair_checksum=str(
                sum(
                    f * g
                    for f, g in zip(
                        the_map.column("feature_idx").to_pylist(),
                        the_map.column("genome_idx").to_pylist(),
                        strict=True,
                    )
                )
            ),
        ),
    )
    # The reference genome map stream, which every reader map below serves.
    rec["genome_map_readers"] = {
        _GENOME_MAP_TICKET: lambda: the_map.select(["feature_idx", "genome_idx"]).to_reader()
    }

    def _exclusion(*args, **kwargs):
        rec["exclusion_fetched"] = True
        return [{"feature_idx": f} for f in blocked_features]

    monkeypatch.setattr(ftc, "_fetch_reference_exclusion", _exclusion)

    def _mint_ids(
        base_url,
        token,
        *,
        alignment_idx,
        prep_sample_idx,
        include_deprecated=False,
        include_deprecated_upstream=False,
    ):
        rec.setdefault("flags", []).append(("identifier", alignment_idx, include_deprecated))
        rec["minted_cohort"] = prep_sample_idx
        return [i for i in _IDENTIFIERS if i["prep_sample_idx"] in prep_sample_idx]

    monkeypatch.setattr(ftc, "_mint_exported_identifiers", _mint_ids)

    def _mint_features(base_url, token, *, genome_idx):
        """Stands in for the exported-feature mint. Answers with each genome's own
        accession, which is what the real mint does whenever that accession is unique
        in the published namespace — `feature_handles` overrides it for the tests that
        need a handle the accession would not produce."""
        rec["minted_genomes"] = list(genome_idx)
        resolved = (
            {e["genome_idx"]: e["source_id"] for e in (map_entries or _MAP_ENTRIES)}
            if feature_handles is None
            else feature_handles
        )
        return [
            {
                "genome_idx": g,
                "export_feature_id": resolved[g],
                "accession": resolved[g],
                "accession_published": True,
            }
            for g in genome_idx
        ]

    monkeypatch.setattr(ftc, "_mint_exported_features", _mint_features)

    def _mint_processing(
        base_url,
        token,
        *,
        alignment_idx,
        prep_sample_idx,
        include_deprecated=False,
        include_deprecated_upstream=False,
    ):
        """The processing mint, answering `QP<alignment_idx + 4>` (QP7 for the
        reference alignment). `prep_sample_idx` authorizes and is not part of the
        handle, so the fake records it to prove the cohort is what gets sent."""
        rec["processing_cohort"] = list(prep_sample_idx)
        rec.setdefault("flags", []).append(("processing", alignment_idx, include_deprecated))
        rec.setdefault("processing_minted", {})[alignment_idx] = list(prep_sample_idx)
        return f"QP{alignment_idx + 4}"

    monkeypatch.setattr(ftc, "_mint_exported_processing", _mint_processing)
    monkeypatch.setattr(
        ftc,
        "_fetch_reference",
        lambda *a, **k: {
            "reference_idx": 9,
            "name": "gg2",
            "version": "2022.10",
            "kind": "sequence_reference",
            "status": "active",
            "is_host": False,
            "created_by_idx": 1,
            "created_at": "2026-01-01T00:00:00Z",
        },
    )

    def _alignment_ticket(
        base_url,
        token,
        *,
        alignment_idx,
        prep_sample_idx,
        columns,
        include_deprecated=False,
        include_deprecated_upstream=False,
        as_of_event=None,
        upstreams_read=None,
        exact=False,
    ):
        rec.setdefault("flags", []).append(("doget", alignment_idx, include_deprecated))
        rec.setdefault("doget_as_of", []).append(as_of_event)
        rec["columns"] = list(columns)
        rec["ticket_cohort"] = list(prep_sample_idx)
        return _ALIGNMENT_TICKET

    def _reference_ticket(base_url, token, *, reference_idx, table):
        """One helper signs every reference table now, so the fake dispatches on the
        table name the same way the route does."""
        rec["reference_idx"] = reference_idx
        if table == ftc._TAXONOMY_TABLE:
            rec["taxonomy_minted"] += 1
            return _TAXONOMY_TICKET
        if table == ftc._PHYLOGENY_TABLE:
            rec["phylogeny_minted"] += 1
            return _PHYLOGENY_TICKET
        rec["lengths_minted"] += 1
        return _LENGTHS_TICKET

    monkeypatch.setattr(ftc, "_create_alignment_doget_ticket", _alignment_ticket)
    monkeypatch.setattr(ftc, "create_reference_doget_ticket", _reference_ticket)

    rows = _ALIGNMENT if alignment is None else alignment
    readers = {
        # The signed cohort IS the scope on the real data plane — it serves exactly the
        # prep_samples the ticket carries — so the fake filters by it too. Streaming
        # rows outside the cohort would otherwise look like a passing build here and a
        # relabel refusal in production.
        _ALIGNMENT_TICKET: lambda: _alignment_reader(
            rec["columns"], [r for r in rows if r[0] in rec["ticket_cohort"]]
        ),
        _LENGTHS_TICKET: _lengths_reader,
        _TAXONOMY_TICKET: lambda: _taxonomy_reader(
            _TAXONOMY if taxonomy_rows is None else taxonomy_rows
        ),
        _PHYLOGENY_TICKET: lambda: _phylogeny_reader(
            _PHYLOGENY if phylogeny_rows is None else phylogeny_rows
        ),
        **rec["genome_map_readers"],
    }
    monkeypatch.setattr("pyarrow.flight.FlightClient", lambda url: _FakeFlightClient(url, readers))
    return rec


def _table_rows(path, *, fmt="parquet") -> list[tuple]:
    reader = "read_parquet" if fmt == "parquet" else "read_biom"
    with connect_with_miint() as conn:
        return sorted(conn.execute(f"SELECT * FROM {reader}('{path}')").fetchall())


def test_a_pooled_build_writes_the_public_table_and_its_map(monkeypatch, tmp_path, capsys):
    """The whole recipe, from an alignment_idx to a file a user publishes: public
    handles on both axes, and the identifier map beside it with the warning that it is
    the one artifact not to ship."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0

    assert _table_rows(args.output) == [
        ("QM1", "GCF_100", 1.0),
        ("QM1", "GCF_200", 1.0),
        ("QM2", "GCF_200", 1.0),
    ]
    assert (tmp_path / "table.exported-identifier.json").is_file()
    out = capsys.readouterr().out
    assert ftc.IDENTIFIER_MAP_NOTE in out
    assert str(args.output) in out
    # The reference came from the alignment's own params, never from a flag.
    assert rec["reference_idx"] == 9
    assert all(client.closed for client in _FakeFlightClient.instances)


def test_the_per_sample_scope_reaches_the_survivor_set(monkeypatch, tmp_path):
    """The one thing a wrong wiring here would hide: `--coverage-scope` silently
    ignored still produces a plausible table, just the pooled one. G200 clears 1%
    only when the two samples' intervals are unioned, so its absence is the proof the
    flag arrived."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, coverage_scope=ft.CoverageScope.PER_SAMPLE.value)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _table_rows(args.output) == [("QM1", "GCF_100", 1.0)]


def test_a_zero_threshold_never_opens_the_lengths_stream(monkeypatch, tmp_path):
    """At 0 every genome with any alignment qualifies, so there is no coverage
    calculation — and the lengths stream is its only consumer. Observed at the
    boundary rather than in the output, because a wasted whole-reference stream
    produces exactly the same table."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, coverage_threshold=0.0)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["lengths_minted"] == 0
    # The genome map is streamed on a client of its own, before the analytic's.
    map_client, analytic_client = _FakeFlightClient.instances
    assert map_client.tickets == [_GENOME_MAP_TICKET]
    assert analytic_client.tickets == [_ALIGNMENT_TICKET]
    # Every genome survives, including the one a 1% threshold drops per-sample.
    assert len(_table_rows(args.output)) == 3


def test_an_ungated_build_leaves_cigar_off_the_wire(monkeypatch, tmp_path):
    """`cigar` is ~96% of an alignment row and the analytic never reads it, so the
    default projection must not carry it — that is what the signed column list is
    for."""
    rec = _patched(monkeypatch)
    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 0
    assert rec["columns"] == list(ft.ALIGNMENT_COLUMNS)
    assert "cigar" not in rec["columns"]


def test_a_gate_requests_its_columns_and_filters_the_table(monkeypatch, tmp_path):
    """A gate pays for `cigar` and `mate_position` on the wire and must be seen to
    change the result: dropping sample 1's 60 bp of G200 takes that genome under 1%
    pooled, so the gate reaches the coverage filter and not just the counts."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, min_identity=0.9)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["columns"] == [*ft.ALIGNMENT_COLUMNS, "cigar", "mate_position"]
    assert _table_rows(args.output) == [("QM1", "GCF_100", 1.0)]


def test_the_gate_pools_mates_by_default(monkeypatch, tmp_path):
    """`paired=True` is correct for single-end rows too (their partition is one row),
    and getting it wrong in the cheap direction is a silent correctness loss — so the
    default is the safe one, and `mate_position` riding the projection above is what
    that costs."""
    rec = _patched(monkeypatch)
    ftc._handle_feature_table_build(_namespace(tmp_path, min_query_coverage=0.5), parser=None)
    assert "mate_position" in rec["columns"]

    rec = _patched(monkeypatch)
    unpaired = _namespace(
        tmp_path, min_query_coverage=0.5, unpaired_gate=True, output=tmp_path / "b.parquet"
    )
    ftc._handle_feature_table_build(unpaired, parser=None)
    assert "mate_position" not in rec["columns"]


def test_a_circular_gate_counts_a_read_the_reference_origin_split(monkeypatch, tmp_path):
    """The mode end to end. Feature 20 is 10 kb and read 2 crosses its origin: two
    records covering half the read each, which the per-record gate at 0.9 discards and
    the pooled one keeps. The two records are one read, so the table counts it once."""
    split = [
        (1, 1, 10, 0, 0, 500, "500="),
        (1, 2, 20, 0, 9_000, 10_000, "1000=1000S"),
        (1, 2, 20, 2048, 0, 1_000, "1000H1000="),
    ]
    rec = _patched(monkeypatch, alignment=split)
    args = _namespace(tmp_path, circular_gate=True, coverage_threshold=0.0)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    # `mate_position` does not ride: the circular axis tells mates apart by the read1 bit.
    assert rec["columns"] == [*ft.ALIGNMENT_COLUMNS, "cigar"]
    assert _table_rows(args.output) == [("QM1", "GCF_100", 1.0), ("QM1", "GCF_200", 1.0)]

    per_record = _patched(monkeypatch, alignment=split)
    dropped = _namespace(
        tmp_path,
        min_query_coverage=ft.CIRCULAR_MIN_COVERAGE,
        coverage_threshold=0.0,
        output=tmp_path / "b.parquet",
    )
    assert ftc._handle_feature_table_build(dropped, parser=None) == 0
    assert _table_rows(dropped.output) == [("QM1", "GCF_100", 1.0)]
    assert per_record["columns"] != rec["columns"]


def test_a_circular_gate_streams_the_lengths_even_with_no_coverage_filter(monkeypatch, tmp_path):
    """It asks how much of a read one contig explains, so it needs a length per feature —
    a whole-reference read the ungated path skips entirely at threshold 0."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, coverage_threshold=0.0)
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["lengths_minted"] == 0

    rec = _patched(monkeypatch)
    circular = _namespace(
        tmp_path, circular_gate=True, coverage_threshold=0.0, output=tmp_path / "b.parquet"
    )
    assert ftc._handle_feature_table_build(circular, parser=None) == 0
    assert rec["lengths_minted"] == 1


def test_the_circular_thresholds_reach_the_predicate(monkeypatch, tmp_path):
    """They are parameters, so a caller can move them: the same slice keeps the split
    read at the default 0.90 coverage floor and loses it when the floor is raised past
    what the read explains."""
    partial = [
        (1, 1, 10, 0, 0, 500, "500="),
        (1, 2, 20, 0, 9_000, 10_000, "1000=1000S"),  # half the read, alone
    ]
    _patched(monkeypatch, alignment=partial)
    strict = _namespace(tmp_path, circular_gate=True, coverage_threshold=0.0)
    assert ftc._handle_feature_table_build(strict, parser=None) == 0
    assert _table_rows(strict.output) == [("QM1", "GCF_100", 1.0)]

    _patched(monkeypatch, alignment=partial)
    lax = _namespace(
        tmp_path,
        circular_gate=True,
        circular_min_coverage=0.4,
        coverage_threshold=0.0,
        output=tmp_path / "b.parquet",
    )
    assert ftc._handle_feature_table_build(lax, parser=None) == 0
    assert _table_rows(lax.output) == [("QM1", "GCF_100", 1.0), ("QM1", "GCF_200", 1.0)]


def test_a_circular_threshold_without_the_mode_is_refused_not_ignored(
    monkeypatch, tmp_path, capsys
):
    """A flag that only says HOW to judge does nothing on its own — the same shape as
    `--unpaired-gate` alone, and the same refusal. Silently building an UNGATED table
    from a command that named a threshold is the failure this closes."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, circular_min_coverage=0.5)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "--circular-min-coverage" in err and "--circular-gate" in err
    assert "alignments_fetched" not in rec
    assert not args.output.exists()


def test_the_circular_thresholds_default_only_when_omitted(monkeypatch, tmp_path):
    """Given, they are used; omitted, the shared constants are. The namespace cannot
    tell those apart from the value alone, which is why the flags default to a
    sentinel."""
    _patched(monkeypatch)
    gate = ftc._gate_from_args(_namespace(tmp_path, circular_gate=True))
    assert (gate.circular_min_coverage, gate.circular_min_identity) == (
        ft.CIRCULAR_MIN_COVERAGE,
        ft.CIRCULAR_MIN_IDENTITY,
    )
    gate = ftc._gate_from_args(_namespace(tmp_path, circular_gate=True, circular_min_coverage=0.5))
    assert (gate.circular_min_coverage, gate.circular_min_identity) == (
        0.5,
        ft.CIRCULAR_MIN_IDENTITY,
    )


def test_the_identity_term_can_be_dropped_for_an_alignment_that_cannot_be_scored(
    monkeypatch, tmp_path
):
    """`--circular-min-identity none` is the documented escape hatch: pooled identity is
    NULL on a legacy-`M` CIGAR and `NULL >= 0` is NULL too, so a threshold of 0 does not
    express it. Reaching the dataclass's `None` is the whole point."""
    _patched(monkeypatch)
    gate = ftc._gate_from_args(_namespace(tmp_path, circular_gate=True, circular_min_identity=None))
    assert gate.circular_min_identity is None
    assert gate.circular_min_coverage == ft.CIRCULAR_MIN_COVERAGE


def test_a_circular_gate_with_a_cigar_threshold_is_refused_before_any_round_trip(
    monkeypatch, tmp_path, capsys
):
    """Two different questions, and combining them drops exactly the split records the
    pooling exists to rescue. Refused from the flags alone, before the first REST call."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, circular_gate=True, min_query_coverage=0.9)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "--circular-min-identity" in capsys.readouterr().err
    assert "alignments_fetched" not in rec


def test_a_circular_gate_with_the_unpaired_flag_is_refused(monkeypatch, tmp_path, capsys):
    """`--unpaired-gate` says how to pool a placement's mates, which the circular axis
    does not do — so together they say nothing coherent."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, circular_gate=True, unpaired_gate=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "--unpaired-gate" in capsys.readouterr().err


def test_an_unpaired_gate_over_paired_reads_is_refused(monkeypatch, tmp_path, capsys):
    """The escape hatch exists (a slice whose mates did not both map cannot be pooled),
    so it can also be reached by mistake — and judging a placement's mates
    independently orphans one of them without any error. The refusal has to arrive as
    a message and a non-zero exit."""
    paired = [(1, 1, 10, 1, 0, 500, "500="), (1, 1, 10, 1, 500, 1000, "500=", 0)]
    _patched(monkeypatch, alignment=paired)
    args = _namespace(tmp_path, min_identity=0.9, unpaired_gate=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "paired" in capsys.readouterr().err
    assert not args.output.exists()


def test_unpaired_gate_alone_is_refused_before_any_round_trip(monkeypatch, tmp_path, capsys):
    """`--unpaired-gate` only says how to judge a gate, so on its own it silently does
    nothing — the same shape as a gate with no threshold, which the shared module refuses
    for the same reason. It needs nothing but the flags, so it is refused before the
    first REST call rather than after two."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, unpaired_gate=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "--unpaired-gate" in capsys.readouterr().err
    assert "alignments_fetched" not in rec
    assert not _FakeFlightClient.instances


def test_an_unreachable_control_plane_is_named_not_traced(monkeypatch, tmp_path, capsys):
    """No HTTP response at all — the control plane is down, or --base-url is wrong. A
    transport traceback tells a user nothing they can act on."""

    def _refused(*args, **kwargs):
        raise httpx.ConnectError("connection refused")

    _patched(monkeypatch)
    monkeypatch.setattr(ftc, "_fetch_pool_alignments", _refused)

    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 1
    assert "--base-url" in capsys.readouterr().err


def test_a_flight_failure_is_named_not_traced(monkeypatch, tmp_path, capsys):
    """The data plane's half of the recipe fails on its own terms — an expired ticket, a
    dead instance — and must arrive as a message, not a gRPC traceback."""
    import pyarrow.flight as flight

    rec = _patched(monkeypatch)

    def _dead_stream(self, ticket, *options):
        rec["reached_flight"] = True
        raise flight.FlightUnavailableError("data plane unavailable")

    monkeypatch.setattr(_FakeFlightClient, "do_get", _dead_stream)

    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 1
    assert rec["reached_flight"]
    assert "flight error" in capsys.readouterr().err
    assert all(client.closed for client in _FakeFlightClient.instances)


def test_a_cohort_named_on_the_command_line_is_what_gets_signed(monkeypatch, tmp_path):
    """The explicit list has to reach BOTH the ticket and the mint, not just one of
    them. And narrowing it is not a filter on the same answer: dropping sample 2 takes
    G200's pooled breadth from 1.2% to 0.6%, so the genome leaves the table — which is
    why the cohort is part of the scientific question rather than a convenience.
    """
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, prep_sample_idx=[1])

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["ticket_cohort"] == [1]
    assert rec["minted_cohort"] == [1]
    assert _table_rows(args.output) == [("QM1", "GCF_100", 1.0)]


def test_an_omitted_cohort_resolves_to_the_pools_mintable_set(monkeypatch, tmp_path):
    """The cohort route returns what is both readable by the caller and completed for
    this alignment — a valid mint body by construction — so the common case needs no
    sample list at all."""
    rec = _patched(monkeypatch)
    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 0
    assert rec["ticket_cohort"] == [1, 2]


def test_an_empty_resolved_cohort_says_so_before_minting_anything(monkeypatch, tmp_path, capsys):
    """Empty is a legitimate answer from the cohort route ('nothing here you may
    mint'), but it is not a table: both mints reject an empty cohort, and a 422 from
    the far end would name a body the user never wrote."""
    _patched(monkeypatch, cohort=[])
    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 1
    err = capsys.readouterr().err
    assert "no prep_sample" in err
    assert not _FakeFlightClient.instances


def test_a_genome_map_over_the_cap_stops_the_build_with_the_size(monkeypatch, tmp_path, capsys):
    """The route refuses over its cap rather than truncating, because a lookup table
    silently missing rows yields a WRONG table. The 413 and the real size it names
    have to reach the user."""
    detail = "Genome map for reference 9 has 400000 entries, over the 250000 maximum"

    def _too_big(*args, **kwargs):
        request = httpx.Request("GET", "http://cp/genome-map")
        raise httpx.HTTPStatusError(
            detail, request=request, response=httpx.Response(413, text=detail, request=request)
        )

    _patched(monkeypatch)
    monkeypatch.setattr(ftc, "_create_genome_map_ticket", _too_big)
    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 1
    err = capsys.readouterr().err
    assert "413" in err
    assert "400000" in err


def test_an_existing_output_is_refused_before_any_streaming(monkeypatch, tmp_path, capsys):
    """The recipe streams a cohort's alignment and a whole reference before it has
    anything to write, so discovering the collision at the end would waste all of it —
    and the file it would collide with may be one somebody published."""
    _patched(monkeypatch)
    args = _namespace(tmp_path)
    args.output.write_text("an earlier run")

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "refusing to overwrite" in capsys.readouterr().err
    assert args.output.read_text() == "an earlier run"
    assert not _FakeFlightClient.instances


def test_a_mint_answering_one_handle_for_two_genomes_stops_the_build(monkeypatch, tmp_path, capsys):
    """A BIOM write SUMS duplicate (feature_id, sample_id) pairs, so merging two
    organisms under one handle would never surface in the file.

    The published namespace is UNIQUE across the mint's live rows, so the server cannot
    answer this way — a genome whose accession is taken gets a `QF<n>`. What this pins
    is the client-side backstop: it exits non-zero with the message and leaves nothing
    behind.

    A genome with no label at all is not reachable either: the mint is asked for the
    roll-up's OWN output, so the label set covers the counts by construction.
    """
    _patched(monkeypatch, feature_handles={100: "GCF_1", 200: "GCF_1"})
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "merges genomes" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


def test_the_row_labels_are_minted_only_for_the_genomes_actually_published(monkeypatch, tmp_path):
    """A public handle is a durable act, so the mint is asked for the genomes the
    roll-up EMITTED — not for every genome in the reference. Minting the reference's
    whole set because a table mentioned it would leave permanent public identifiers for
    rows nobody published.

    At this threshold G200 (0.012 breadth) fails and G100 (0.5) survives, so the map
    covers two genomes and exactly one is minted for.
    """
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, coverage_threshold=0.02)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["minted_genomes"] == [100]


def test_biom_is_written_when_asked_for(monkeypatch, tmp_path):
    """The other format, read back through miint's own reader: the same numbers, so
    the choice is only about who opens the file next."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, format="biom", output=tmp_path / "table.biom")

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _table_rows(args.output, fmt="biom") == [
        ("QM1", "GCF_100", 1.0),
        ("QM1", "GCF_200", 1.0),
        ("QM2", "GCF_200", 1.0),
    ]


def test_an_empty_cohort_result_still_writes_a_readable_table(monkeypatch, tmp_path):
    """Every genome dropped by the threshold is a legitimate answer, and it must be a
    real file rather than an error or an absent one — the path a caller exercises least
    and would notice last."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, coverage_threshold=1.0)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _table_rows(args.output) == []


def test_the_data_plane_url_reaches_the_flight_client(monkeypatch, tmp_path):
    _patched(monkeypatch)
    args = _namespace(tmp_path, data_plane_url="grpc+tls://qiita.example.com:443")
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _FakeFlightClient.instances[0].url == "grpc+tls://qiita.example.com:443"


# The flags a valid `build` needs, so each parser test states only its own delta
# instead of re-spelling thirteen argv elements. A `None` value drops the flag.
_BUILD_FLAGS = {
    "--sequencing-run-idx": "4",
    "--sequenced-pool-idx": "5",
    "--alignment-idx": "3",
    "--coverage-threshold": "0.01",
    "--output": "/tmp/ft/gut.parquet",
    "--data-plane-url": "grpc://dp:50051",
}


def _build_argv(**overrides) -> list[str]:
    """`feature-table build` argv from `_BUILD_FLAGS`, with `--flag-name` written as
    `flag_name=`. A value of `None` omits the flag; a list repeats it."""
    flags = _BUILD_FLAGS | {f"--{name.replace('_', '-')}": v for name, v in overrides.items()}
    argv = ["feature-table", "build"]
    for flag, value in flags.items():
        if value is None:
            continue
        for one in value if isinstance(value, list) else [value]:
            argv += [flag, one]
    return argv


def test_parser_wires_the_build_with_parquet_and_pooled_as_defaults():
    from pathlib import Path

    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(_build_argv())
    assert args.handler is ftc._handle_feature_table_build
    assert args.output == Path("/tmp/ft/gut.parquet")
    assert args.format == ftc.DEFAULT_TABLE_FORMAT == "parquet"
    assert args.coverage_scope == ft.CoverageScope.POOLED.value
    assert args.coverage_threshold == 0.01
    assert args.prep_sample_idx is None  # omitted -> resolved from the pool
    assert args.min_identity is None and args.min_query_coverage is None
    assert args.unpaired_gate is False
    assert args.circular_gate is False
    # Omitted is a sentinel, not the threshold: passing one without --circular-gate has
    # to be distinguishable from not passing it at all.
    assert args.circular_min_coverage is _UNSET
    assert args.circular_min_identity is _UNSET


def test_parser_takes_the_circular_mode_and_its_two_thresholds():
    """Both are settable on the command, which is the point of them being parameters."""
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(
        _build_argv(circular_min_coverage="0.8", circular_min_identity="0.99") + ["--circular-gate"]
    )
    assert args.circular_gate is True
    assert (args.circular_min_coverage, args.circular_min_identity) == (0.8, 0.99)

    # `none` drops the identity term, the way `--lane none` spells a NULL lane.
    dropped = _build_parser().parse_args(
        _build_argv(circular_min_identity="none") + ["--circular-gate"]
    )
    assert dropped.circular_min_identity is None


def test_parser_takes_a_repeated_cohort_and_the_per_sample_scope():
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(
        _build_argv(
            prep_sample_idx=["1", "2"],
            coverage_scope="per-sample",
            coverage_threshold="0",
            min_identity="0.95",
            format="biom",
            output="/tmp/ft/gut.biom",
        )
    )
    assert args.prep_sample_idx == [1, 2]
    assert args.coverage_scope == ft.CoverageScope.PER_SAMPLE.value
    assert args.min_identity == 0.95
    assert args.format == "biom"


@pytest.mark.parametrize(
    "missing", ["alignment_idx", "coverage_threshold", "output", "data_plane_url"]
)
def test_parser_rejects_a_build_missing_any_required_flag(missing):
    from qiita_control_plane.cli.user._parser import _build_parser

    with pytest.raises(SystemExit):
        _build_parser().parse_args(_build_argv(**{missing: None}))


@pytest.mark.parametrize("value", ["1.5", "-0.1", "not-a-number"])
def test_parser_rejects_a_threshold_that_is_not_a_proportion(value):
    """The thresholds are proportions in [0, 1] and a bad one is a usage error, caught
    at parse time rather than after a cohort's worth of streaming."""
    from qiita_control_plane.cli.user._parser import _build_parser

    with pytest.raises(SystemExit):
        _build_parser().parse_args(_build_argv(coverage_threshold=value))


# ---------------------------------------------------------------------------
# The taxonomy sidecar
# ---------------------------------------------------------------------------


def test_the_taxonomy_sidecar_names_exactly_the_tables_rows(monkeypatch, tmp_path, capsys):
    """The point of both files coming from one mint: they join on one column.

    G100 is classified to genus and reports a blank species; G200's taxonomy row is all
    NULL, which is how ingest records an unclassified feature — it appears with NULL
    ranks rather than being left out, because a row missing from the sidecar reads as
    though it were unclassified anyway and there would be no way to tell.
    """
    _patched(monkeypatch)
    args = _namespace(tmp_path, taxonomy=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    sidecar = tmp_path / "table.taxonomy.parquet"
    assert sidecar.exists()
    assert str(sidecar) in capsys.readouterr().out

    with connect_with_miint() as conn:
        rows = conn.execute(
            f"SELECT * FROM read_parquet('{sidecar}') ORDER BY feature_id"
        ).fetchall()
        columns = [
            r[0]
            for r in conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{sidecar}')").fetchall()
        ]

    assert columns == list(ft.TAXONOMY_SIDECAR_COLUMNS)
    assert rows == [
        (
            "GCF_100",
            "d__Bacteria",
            "p__Bacillota",
            "c__Bacilli",
            "o__Lactobacillales",
            "f__Listeriaceae",
            "g__Listeria",
            "s__",
            None,
        ),
        ("GCF_200", None, None, None, None, None, None, None, None),
    ]
    # The join key is the table's own, not a second vocabulary.
    assert {r[0] for r in rows} == {r[1] for r in _table_rows(args.output)}


def test_no_sidecar_is_written_without_the_flag(monkeypatch, tmp_path):
    """And no taxonomy ticket is minted either — a whole reference's taxonomy is not
    something to stream for a caller who did not ask for it."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["taxonomy_minted"] == 0
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "table.exported-identifier.json",
        "table.manifest.json",
        "table.parquet",
    ]


def test_a_blocked_lowest_contig_does_not_unclassify_its_genome(monkeypatch, tmp_path):
    """The exclusion case, end to end. G200's two contigs: the lower one is excluded so
    the stream carries no row for it, and the higher one is classified. The genome must
    publish the surviving member's lineage rather than tiling as unclassified.
    """
    _patched(
        monkeypatch,
        map_entries=[
            {"feature_idx": 10, "genome_idx": 100, "source": "refseq", "source_id": "GCF_100"},
            {"feature_idx": 20, "genome_idx": 200, "source": "refseq", "source_id": "GCF_200"},
            {"feature_idx": 21, "genome_idx": 200, "source": "refseq", "source_id": "GCF_200"},
        ],
        # No row for feature 20 at all — that is what an exclusion looks like here.
        taxonomy_rows=[
            (10, "Bacteria", None, None, None, None, None, None, None),
            (21, "Archaea", None, None, None, None, None, None, None),
        ],
    )
    args = _namespace(tmp_path, taxonomy=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    with connect_with_miint() as conn:
        rows = conn.execute(
            f"SELECT feature_id, domain FROM read_parquet("
            f"'{tmp_path / 'table.taxonomy.parquet'}') ORDER BY feature_id"
        ).fetchall()
    assert rows == [("GCF_100", "d__Bacteria"), ("GCF_200", "d__Archaea")]


def test_a_reference_whose_taxonomy_repeats_a_feature_is_refused(monkeypatch, tmp_path, capsys):
    """Two rows for one feature, which the reference's own ingest forbids — and here they
    disagree, one calling feature 10 Bacteria and the other Archaea.

    The reduction resolves a repeat to one row per genome, so nothing downstream can see
    it: the sidecar would be the right SHAPE and carry whichever lineage the scan reached.
    That is why the repeat is measured on the streamed taxonomy instead.
    """
    _patched(
        monkeypatch,
        taxonomy_rows=[
            (10, "Bacteria", None, None, None, None, None, None, None),
            (10, "Archaea", None, None, None, None, None, None, None),
            (20, None, None, None, None, None, None, None, None),
        ],
    )
    args = _namespace(tmp_path, taxonomy=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "more than one row" in capsys.readouterr().err
    assert not list(tmp_path.iterdir()), "no half-bundle survives a refused sidecar"


def test_alignments_to_features_with_no_genome_are_reported(monkeypatch, tmp_path, capsys):
    """The roll-up's INNER JOIN to the map drops them silently, and for some references
    that is most of the data streamed. Nothing else in the recipe would ever mention it,
    so a table that is a fraction of the alignment says so.
    """
    _patched(
        monkeypatch,
        map_entries=[
            {"feature_idx": 10, "genome_idx": 100, "source": "refseq", "source_id": "GCF_100"},
        ],
    )
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    err = capsys.readouterr().err
    assert "no genome in this reference" in err
    assert "2 of 3 alignment rows" in err


# ---------------------------------------------------------------------------
# The sheared tree
# ---------------------------------------------------------------------------


def _tree_rows(path) -> list[tuple]:
    with connect_with_miint() as conn:
        return conn.execute(
            f"SELECT name, branch_length, is_tip FROM read_parquet('{path}') ORDER BY node_index"
        ).fetchall()


def test_the_tree_is_sheared_to_the_published_rows_and_keeps_their_distances(monkeypatch, tmp_path):
    """Why shearing rather than filtering: c30 drops because feature 30 has
    no genome, `inner` is left with one child and collapses, and c10's branch becomes
    0.2 + 0.1 — the distance it had in the whole tree. Tips are named the way the table's
    rows are, so the two files join on one column."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    rows = _tree_rows(tmp_path / "table.tree.parquet")

    tips = {name: branch for name, branch, is_tip in rows if is_tip}
    assert tips == pytest.approx({"GCF_100": 0.3, "GCF_200": 0.3})
    # Two tips and the new root, which the shear leaves unnamed — `inner` is gone.
    assert [name for name, _, is_tip in rows if not is_tip] == [""]


def test_a_published_genome_whose_only_tip_is_blocked_stops_the_build(
    monkeypatch, tmp_path, capsys
):
    """The exclusion contract the phylogeny defers to, applied. Feature 10 is G100's only
    tip; blocking it leaves the genome published — nothing blocked its counts — with no
    position in the tree that a curator accepts.

    The blocklist is a REST read of its own because the phylogeny stream cannot carry it:
    unlike the alignment and the taxonomy, it has no exclusion-aware view.
    """
    rec = _patched(monkeypatch, blocked_features=[10])
    args = _namespace(tmp_path, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert rec["exclusion_fetched"]
    err = capsys.readouterr().err
    assert "GCF_100" in err
    assert "blocked" in err
    assert not list(tmp_path.iterdir())


def test_no_tree_is_written_or_streamed_without_the_flag(monkeypatch, tmp_path):
    """A whole reference's tree is the largest stream in this recipe, so the flag has to
    gate the ticket mint too, not just the file."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["phylogeny_minted"] == 0
    assert not (tmp_path / "table.tree.parquet").exists()


def test_both_companions_land_beside_the_table_when_both_are_asked_for(monkeypatch, tmp_path):
    """Four files, and the same `feature_id` vocabulary across all three that carry one."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, taxonomy=True, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "table.exported-identifier.json",
        "table.manifest.json",
        "table.parquet",
        "table.taxonomy.parquet",
        "table.tree.parquet",
    ]
    published = {feature_id for _, feature_id, _ in _table_rows(tmp_path / "table.parquet")}
    tips = {name for name, _, is_tip in _tree_rows(tmp_path / "table.tree.parquet") if is_tip}
    assert tips == published


def test_a_reference_with_no_tree_stops_the_build_rather_than_writing_a_bundle(
    monkeypatch, tmp_path, capsys
):
    """An absent phylogeny is an empty stream, not an error — the recipe has to notice."""
    _patched(monkeypatch, phylogeny_rows=[])
    args = _namespace(tmp_path, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "no phylogeny" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


def test_a_published_genome_with_two_tips_stops_the_build(monkeypatch, tmp_path, capsys):
    """A contig-level tree for a genome the table publishes as one row. The shear would
    accept it and emit both tips under the one handle."""
    both_contigs_of_g100 = [
        (0, "c10", 0.2, 2, True, 10),
        (1, "c11", 0.5, 2, True, 11),
        (2, "inner", 0.1, 4, False, None),
        (3, "c20", 0.3, 4, True, 20),
        (4, "", None, None, False, None),
    ]
    _patched(
        monkeypatch,
        map_entries=[
            *_MAP_ENTRIES,
            {"feature_idx": 11, "genome_idx": 100, "source": "refseq", "source_id": "GCF_100"},
        ],
        phylogeny_rows=both_contigs_of_g100,
    )
    args = _namespace(tmp_path, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "GCF_100" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


def test_a_duckdb_failure_is_named_not_traced(monkeypatch, tmp_path, capsys):
    """The analytic runs on the caller's own machine, so duckdb's own failures are the
    ones a user is most likely to hit and least able to place: an out-of-memory shearing
    a six-figure tree says nothing about whose memory ran out.

    Raised at the shear because that is the recipe's peak, but the handler's clause is
    what is under test — any duckdb call in the recipe has the same exposure.
    """
    import duckdb

    def _oom(_con, **_):
        raise duckdb.OutOfMemoryException("failed to allocate block of 256MB")

    _patched(monkeypatch)
    monkeypatch.setattr(ftc, "_shear_tree", _oom)

    assert ftc._handle_feature_table_build(_namespace(tmp_path, tree=True), parser=None) == 1
    err = capsys.readouterr().err
    assert "on this machine" in err
    assert "256MB" in err
    assert not list(tmp_path.iterdir())


def test_an_empty_cohort_still_writes_a_readable_tree(monkeypatch, tmp_path):
    """Every genome dropped by the threshold is a legitimate answer, and the bundle stays
    whole: an empty table, an empty sidecar, an empty tree. `shear_tree` raises rather
    than shearing a tree to nothing, so the empty case cannot go through it — and reaching
    it left a raw `InvalidInputException` escaping as a traceback, past every `except` the
    handler has."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, coverage_threshold=1.0, taxonomy=True, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _table_rows(args.output) == []
    assert _tree_rows(tmp_path / "table.tree.parquet") == []
    with connect_with_miint() as conn:
        described = conn.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{tmp_path / 'table.tree.parquet'}')"
        ).fetchall()
    assert [(r[0], r[1]) for r in described] == list(ft.TREE_SCHEMA.items())


# ---------------------------------------------------------------------------
# The bundle manifest
# ---------------------------------------------------------------------------


def _manifest(tmp_path) -> dict:
    return json.loads((tmp_path / "table.manifest.json").read_text())


def _walk(node, *, keys: set, strings: set) -> None:
    """Every key and every string value anywhere in the document."""
    if isinstance(node, dict):
        for key, value in node.items():
            keys.add(key)
            _walk(value, keys=keys, strings=strings)
    elif isinstance(node, list):
        for item in node:
            _walk(item, keys=keys, strings=strings)
    elif isinstance(node, str):
        strings.add(node)


def test_the_manifest_records_the_processing_by_its_public_handle(monkeypatch, tmp_path):
    """The whole reason the handle exists: a manifest has to say what produced the table,
    and `alignment_idx` is ours. The digest rides alongside because it identifies the
    config by content, which is what somebody reproducing the table actually needs."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    manifest = _manifest(tmp_path)

    # One part, since every sample resolved to the alignment named.
    assert manifest["processing"]["parts"] == [
        {
            "export_processing_id": "QP7",
            "params_hash": canonical_params_hash(_PARAMS).hex(),
            "aligner": "minimap2",
        }
    ]
    assert manifest["processing"]["sample_part"] == {"QM1": "QP7", "QM2": "QP7"}
    # The reference by name and version, resolved rather than carried as an idx.
    assert manifest["processing"]["reference"] == {
        "name": "gg2",
        "version": "2022.10",
        "kind": "sequence_reference",
    }
    # The cohort authorizes the mint and is not part of the handle.
    assert rec["processing_cohort"] == [1, 2]


def test_the_manifest_names_the_cohort_and_the_table_it_describes(monkeypatch, tmp_path):
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    table = _manifest(tmp_path)["table"]

    assert table["cohort"] == ["QM1", "QM2"]
    assert table["rows"] == len(_table_rows(args.output))
    assert table["format"] == "parquet"
    assert table["coverage_scope"] == ft.CoverageScope.POOLED.value
    assert table["coverage_threshold"] == 0.01
    assert table["gate"] is None
    assert rec["minted_cohort"] == [1, 2]


def test_the_manifest_records_the_gate_that_filtered_the_table(monkeypatch, tmp_path):
    """A gate changes which rows exist, so a record of the table that omitted it would
    describe a different table."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, min_identity=0.9)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _manifest(tmp_path)["table"]["gate"] == {
        "min_identity": 0.9,
        "min_query_coverage": None,
        "mates_pooled": True,
    }


def test_the_manifest_records_the_circular_gates_own_thresholds(monkeypatch, tmp_path):
    """The other axis has other keys, and reporting it under the CIGAR ones would record
    a build with two thresholds as one with none."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, circular_gate=True, circular_min_identity=0.99)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _manifest(tmp_path)["table"]["gate"] == {
        "circular_min_coverage": ft.CIRCULAR_MIN_COVERAGE,
        "circular_min_identity": 0.99,
    }


def test_the_manifest_lists_every_file_in_the_bundle_including_itself(monkeypatch, tmp_path):
    """Basenames, so the record does not describe the machine that built it — and the
    list is derived from the same targets the writer uses, not a second guess at them."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, taxonomy=True, tree=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _manifest(tmp_path)["files"] == [
        "table.parquet",
        "table.exported-identifier.json",
        "table.manifest.json",
        "table.taxonomy.parquet",
        "table.tree.parquet",
    ]
    assert sorted(_manifest(tmp_path)["files"]) == sorted(p.name for p in tmp_path.iterdir())


def test_the_manifest_records_what_computed_the_table(monkeypatch, tmp_path):
    """The miint build especially: every bioinformatics primitive is compiled INTO the
    extension, so two clients on different builds can get different numbers from the same
    input. Read from the catalog, since the client's cache never refreshes itself."""
    _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    tools = _manifest(tmp_path)["tools"]

    assert set(tools) == {"duckdb", "miint", "qiita_cli"}
    with connect_with_miint() as conn:
        expected = conn.execute(
            "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'miint'"
        ).fetchone()[0]
    assert tools["miint"] == expected
    assert tools["duckdb"] and tools["qiita_cli"]
    # A path on this machine is not something a published file should carry.
    assert not [value for value in tools.values() if "/" in value]


def test_no_internal_identifier_appears_anywhere_in_the_manifest(monkeypatch, tmp_path):
    """The property the two mints exist to make possible, asserted over the whole
    document rather than field by field — a future field cannot quietly reintroduce one."""
    _patched(monkeypatch)
    args = _namespace(tmp_path, taxonomy=True, tree=True, min_identity=0.5)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    keys: set[str] = set()
    strings: set[str] = set()
    _walk(_manifest(tmp_path), keys=keys, strings=strings)

    assert not [key for key in keys if "idx" in key]
    assert not [value for value in strings if "idx" in value]
    # `shard_ids` and `mask_idx` ride the params blob, which is why the manifest lifts
    # `aligner` out of it rather than copying it whole.
    assert "shard_ids" not in keys
    assert "params" not in keys


def test_a_params_hash_mismatch_stops_the_build_before_anything_is_written(
    monkeypatch, tmp_path, capsys
):
    """The manifest cites the digest as its reproducibility key, so publishing one the
    client never verified would publish a claim it cannot support."""
    rec = _patched(monkeypatch)
    monkeypatch.setattr(
        ftc,
        "_fetch_pool_alignments",
        lambda *a, **k: {
            "alignments": [
                {"alignment_idx": 3, "params": _PARAMS, "params_hash": "00" * 32},
            ]
        },
    )
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "params_hash" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())
    # Both mints, named separately. The processing handle is the one this test's premise
    # is about, and asserting only the identifier mint would prove it just transitively —
    # via an ordering inside `_run_build` that nothing here checks.
    assert "processing_cohort" not in rec, "no public handle for a processing we cannot vouch for"
    assert "minted_cohort" not in rec, "nothing should be minted for a build that cannot run"


def test_a_version_the_manifest_cannot_resolve_is_recorded_as_unknown(monkeypatch, tmp_path):
    """These describe the build, not the data. A run whose table, digests and sidecars are
    all correct must not be thrown away because a version string could not be read — and
    `PackageNotFoundError` is the one that happens, on a from-source run with no installed
    distribution. It is also an ImportError, which no `except` in the handler catches, so
    unguarded it would be a traceback rather than a build.
    """
    _patched(monkeypatch)

    def _absent(name):
        raise ftc.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(ftc.metadata, "version", _absent)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    tools = _manifest(tmp_path)["tools"]
    assert tools["qiita_cli"] == "unknown"
    # The two it could still read are unaffected.
    assert tools["duckdb"] and tools["duckdb"] != "unknown"
    assert tools["miint"] != "unknown"


class _VersionCatalog:
    """A connection stub answering the two version queries. `duckdb_extensions()` cannot be
    made to yield a NULL version through a real install, so the guard for that row is
    pinned here instead of by inspection."""

    def __init__(self, miint_row):
        self._miint_row = miint_row

    def execute(self, sql):
        self._row = ("v1.5.4",) if "SELECT version()" in sql else self._miint_row
        return self

    def fetchone(self):
        return self._row


@pytest.mark.parametrize("miint_row", [None, (None,)], ids=["no-row", "null-version"])
def test_an_unresolvable_miint_version_is_a_string_not_a_json_null(miint_row):
    """A row that is present but carries no version is a non-empty tuple, so testing the
    tuple alone would return None and write `"miint": null` — breaking the declared
    `dict[str, str]` while looking like a working fallback."""
    tools = ftc._tool_versions(_VersionCatalog(miint_row))
    assert tools["miint"] == "unknown"
    assert all(isinstance(value, str) for value in tools.values())


# ---------------------------------------------------------------------------
# The combined (inverted open reference) build: --denovo-alignment-idx.
#
# The analytic's rules are pinned against real miint in qiita-common; what is
# pinned here is this driver's own wiring — the second alignment's summary comes
# from the SAME verified pool listing, the map is fetched per sample and keyed by
# it, the lengths are fetched only for the samples the map named, and the
# reference-only path is untouched.
# ---------------------------------------------------------------------------

_DENOVO_PARAMS = {
    "subject": "assembly",
    "aligner": "minimap2",
    # Same mask as the reference arm's `_PARAMS`; the pairing rule refuses otherwise.
    "mask_idx": 2,
    "processing_idx": 11,
}
_DENOVO_TICKET = b"denovo-alignment-ticket"
_DENOVO_LENGTHS_TICKET = b"denovo-lengths-ticket"
_PLACEMENT_TICKET = b"placement-ticket"
# The placement processing the fake placement ticket streams the runs of.
_PLACEMENT_PROCESSING_IDX = 50


def _placement_candidates(placements, *, stale=(), unplaced=()) -> pa.Table:
    """The candidate stream of `placements` (`(prep_sample_idx, genome_idx, edge_num,
    like_weight_ratio, distal_length, pendant_length, params_hash)` rows of current runs),
    one `stale` row per prep_sample of `stale` and one `unplaced` row per prep_sample of
    `unplaced`, in `ft.PLACEMENT_CANDIDATE_SCHEMA`."""
    rows = [
        (ps, _PLACEMENT_PROCESSING_IDX, genome, edge, lwr, distal, pendant, "current")
        for ps, genome, edge, lwr, distal, pendant, _ in placements
    ]
    rows += [(ps, _PLACEMENT_PROCESSING_IDX, *[None] * 5, "stale") for ps in stale]
    rows += [(ps, *[None] * 6, "unplaced") for ps in unplaced]
    schema = ft.placement_candidate_arrow_schema()
    return pa.Table.from_pylist(
        [dict(zip(schema.names, r, strict=True)) for r in rows], schema=schema
    )


# Sample 1 assembled contig 50; sample 2 assembled the same content-addressed
# contig, under its own genome. Read 2 is placed by BOTH arms — it is the reference
# arm's row on contig 20 — so precedence has something to decide.
_DENOVO_MAP = {
    1: [{"feature_idx": 50, "genome_idx": 900, "source": "qiita", "source_id": "qiita-900"}],
    2: [{"feature_idx": 50, "genome_idx": 901, "source": "qiita", "source_id": "qiita-901"}],
}
_DENOVO_ALIGNMENT = [
    (1, 2, 50, 0, 0, 500, "500="),  # read 2, also placed by the reference arm
    (2, 9, 50, 0, 0, 500, "500="),  # sample 2's own, on the same contig
]
_DENOVO_LENGTHS = [(50, 1000)]
# CheckM scores that clear the default gate.
_PASSING_SCORES = (95.0, 1.0)


def _patched_combined(
    monkeypatch,
    *,
    denovo_map=None,
    denovo_alignment=None,
    resolve=None,
    quality=None,
    placements=None,
    placement_hash="aa11",
    stale=(),
    unplaced=(),
    other_settings=0,
    candidate_stream=None,
):
    """`_patched`, plus the four de novo seams. Returns the same recorder, with
    `denovo_mints` (each `(prep_sample_idx, processing_idx)` whose genome map and
    scores were minted), `denovo_lengths_samples` and `arm_tickets` added. `quality`
    maps a genome_idx to its `(completeness, contamination)`; a genome it does not
    name scores `_PASSING_SCORES`. `placements` is the rows the assembly placement
    route serves, `(prep_sample_idx, genome_idx, edge_id, like_weight_ratio,
    distal_length, pendant_length, placement_params_hash)`,
    each a MAG candidate; `placement_hash`, `stale`, `unplaced` and `other_settings` are
    the answer's metadata (an empty `placement_hash`: no current
    placement). Each call is recorded in `placement_calls`, and the phylogeny streams
    numbered."""
    # The exported-feature mint has to answer for BOTH arms' genomes: a qiita genome
    # is minted a handle exactly as a reference one is, which is the point of the two
    # arms sharing one `qiita.genome` space.
    rec = _patched(
        monkeypatch,
        feature_handles={100: "GCF_100", 200: "GCF_200", 900: "qiita-900", 901: "qiita-901"},
        resolve=resolve,
    )
    rec["denovo_mints"] = []
    rec["denovo_lengths_samples"] = []
    rec["arm_tickets"] = []

    body = {
        "alignments": [
            *_ALIGNMENTS_BODY["alignments"],
            {
                "alignment_idx": 4,
                "params": _DENOVO_PARAMS,
                "params_hash": canonical_params_hash(_DENOVO_PARAMS).hex(),
                "samples_completed": 2,
                "samples_total": 2,
            },
        ]
    }
    monkeypatch.setattr(ftc, "_fetch_pool_alignments", lambda *a, **k: body)

    the_map = _DENOVO_MAP if denovo_map is None else denovo_map

    genome_readers = fake_assembly_genome_reads(
        monkeypatch,
        ftc,
        {(ps, _DENOVO_PARAMS["processing_idx"]): entries for ps, entries in the_map.items()},
        lambda g: (quality or {}).get(g, _PASSING_SCORES),
        record=rec["denovo_mints"],
    )
    rec["placement_calls"] = []

    def _assembly_placement(
        base_url, token, *, processing_idx, prep_sample_idx, reference_idx, cap_fraction
    ):
        rec["placement_calls"].append(
            (processing_idx, list(prep_sample_idx), reference_idx, cap_fraction)
        )
        return AssemblyPlacementTicketResponse(
            ticket=base64.b64encode(_PLACEMENT_TICKET).decode() if placement_hash else None,
            placement_params_hash=placement_hash or None,
            placements_under_other_settings=other_settings,
        )

    monkeypatch.setattr(ftc, "_fetch_assembly_placement", _assembly_placement)
    candidates = (
        _placement_candidates(placements or [], stale=stale, unplaced=unplaced)
        if candidate_stream is None
        else candidate_stream
    )

    def _assembly_ticket(base_url, token, *, prep_sample_idx, processing_idx, table):
        rec["denovo_lengths_samples"].append(prep_sample_idx)
        rec["denovo_lengths_table"] = table
        return _DENOVO_LENGTHS_TICKET

    monkeypatch.setattr(ftc, "_create_assembly_run_doget_ticket", _assembly_ticket)

    # The alignment mint is ONE helper for both arms, dispatching on alignment_idx —
    # exactly as the human cohort route does, which is subject-agnostic.
    #
    # **This fake enforces what the real route enforces**, which the rest of this
    # module's fakes do not need to: `authorize_completed_alignment_cohort` refuses
    # a cohort member with no `alignment_sample` row for that alignment, and a
    # sample that assembled nothing has none — `align-denovo` ends NO_DATA for it
    # before a gate row exists. A fake that signed any cohort would let the driver
    # ask for the whole build's samples and still go green, which is exactly the
    # difference between the two drivers this module exists to catch.
    def _alignment_ticket(
        base_url,
        token,
        *,
        alignment_idx,
        prep_sample_idx,
        columns,
        include_deprecated=False,
        include_deprecated_upstream=False,
        as_of_event=None,
        upstreams_read=None,
        exact=False,
    ):
        rec["arm_tickets"].append(alignment_idx)
        rec["columns"] = list(columns)
        rec["ticket_cohort"] = list(prep_sample_idx)
        if alignment_idx == 4:
            rec["denovo_ticket_cohort"] = list(prep_sample_idx)
            unaligned = sorted(set(prep_sample_idx) - set(the_map))
            if unaligned:
                raise httpx.HTTPStatusError(
                    f"{len(unaligned)} prep_sample(s) not completed for alignment 4",
                    request=httpx.Request("POST", "http://cp"),
                    response=httpx.Response(422),
                )
            return _DENOVO_TICKET
        return _ALIGNMENT_TICKET

    monkeypatch.setattr(ftc, "_create_alignment_doget_ticket", _alignment_ticket)

    denovo_rows = _DENOVO_ALIGNMENT if denovo_alignment is None else denovo_alignment
    readers = {
        _ALIGNMENT_TICKET: lambda: _alignment_reader(
            rec["columns"], [r for r in _ALIGNMENT if r[0] in rec["ticket_cohort"]]
        ),
        _DENOVO_TICKET: lambda: _alignment_reader(
            rec["columns"], [r for r in denovo_rows if r[0] in rec["ticket_cohort"]]
        ),
        _LENGTHS_TICKET: _lengths_reader,
        _DENOVO_LENGTHS_TICKET: lambda: _lengths_reader_rows(_DENOVO_LENGTHS),
        _TAXONOMY_TICKET: lambda: _taxonomy_reader(_TAXONOMY),
        _PHYLOGENY_TICKET: lambda: _phylogeny_reader(_PHYLOGENY, numbered=True),
        _PLACEMENT_TICKET: candidates.to_reader,
        **genome_readers,
        **rec["genome_map_readers"],
    }
    monkeypatch.setattr("pyarrow.flight.FlightClient", lambda url: _FakeFlightClient(url, readers))
    return rec


def _tree_tips(path) -> dict[str, tuple]:
    with connect_with_miint() as conn:
        rows = conn.execute(
            f"SELECT name, branch_length, edge_id, parent_index FROM read_parquet('{path}')"
            " WHERE is_tip"
        ).fetchall()
    return {name: rest for name, *rest in rows}


def test_a_combined_tree_inserts_placed_de_novo_genomes_and_counts_the_rest(
    monkeypatch, tmp_path, capsys
):
    """qiita-900 is placed on c10's edge (edge 0) and becomes a tip beside it; qiita-901
    has no placement, so it is not in the tree, stderr notes it and the manifest counts
    it. One placement read for the de novo part, over its whole cohort, on the table's
    reference."""
    rec = _patched_combined(monkeypatch, placements=[(1, 900, 0, 1.0, 0.05, 0.01, "aa11")])
    args = _combined_tree_args(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    tips = _tree_tips(tmp_path / "table.tree.parquet")

    assert "qiita-900" in tips and "qiita-901" not in tips
    branch, edge_id, parent = tips["qiita-900"]
    assert (branch, edge_id) == (pytest.approx(0.01), None)
    assert parent == tips["GCF_100"][2]
    assert rec["placement_calls"] == [(11, [1, 2], 9, DEFAULT_CAP_FRACTION)]
    assert _manifest(tmp_path)["table"]["denovo"]["tree"] == {
        "cap_fraction": DEFAULT_CAP_FRACTION,
        "placement_params_hashes": ["aa11"],
        "genomes_without_placement": 1,
        "genomes_in_stale_runs": 0,
        "genomes_with_no_current_placement": 0,
    }
    assert (
        "note: 1 published de novo genome(s) have no placement on reference 9's"
        " tree and are left out of it" in capsys.readouterr().err
    )


def test_a_combined_tree_with_every_genome_placed_notes_nothing(monkeypatch, tmp_path, capsys):
    """Both published de novo genomes are placed: both are tips, nothing is counted as
    left out, and stderr has no placement note."""
    _patched_combined(
        monkeypatch,
        placements=[(1, 900, 0, 1.0, 0.05, 0.01, "aa11"), (2, 901, 0, 1.0, 0.05, 0.02, "aa11")],
    )

    assert ftc._handle_feature_table_build(_combined_tree_args(tmp_path), parser=None) == 0
    tips = _tree_tips(tmp_path / "table.tree.parquet")
    assert "qiita-900" in tips and "qiita-901" in tips
    assert _manifest(tmp_path)["table"]["denovo"]["tree"]["genomes_without_placement"] == 0
    assert "placement" not in capsys.readouterr().err


def _candidate_stream(**overrides) -> pa.Table:
    """One current candidate of qiita-900, with columns replaced by `overrides`."""
    table = _placement_candidates([(1, 900, 0, 1.0, 0.05, 0.01, "aa11")])
    for name, array in overrides.items():
        table = table.set_column(table.schema.get_field_index(name), name, array)
    return table


@pytest.mark.parametrize(
    ("stream", "message"),
    [
        (
            _candidate_stream(edge_num=pa.array(["0"], pa.string())),
            "the data plane streamed the placements as",
        ),
        (
            _candidate_stream(run_status=pa.array(["superseded"], pa.string())),
            "run_status ['superseded']",
        ),
    ],
    ids=["types", "status"],
)
def test_a_placement_stream_the_client_does_not_know_is_refused(
    monkeypatch, tmp_path, capsys, stream, message
):
    """A candidate column of another type, and a run_status outside the three, are
    refused before the tree is built: DuckDB's INSERT would cast "0" to 0, and an
    unknown status would be neither a candidate nor a counted gap."""
    _patched_combined(monkeypatch, candidate_stream=stream)

    assert ftc._handle_feature_table_build(_combined_tree_args(tmp_path), parser=None) == 1
    assert message in capsys.readouterr().err
    assert not (tmp_path / "table.tree.parquet").exists()


def _combined_tree_args(tmp_path, **overrides):
    return _namespace(
        tmp_path,
        denovo_alignment_idx=4,
        tree=True,
        **overrides,
    )


def test_a_combined_tree_refuses_an_assembly_with_no_current_placement(
    monkeypatch, tmp_path, capsys
):
    """The route found no placement with the current settings: the build names the
    placements under other settings and the backfill, and writes nothing. With
    --tree-without-denovo-placement it builds, and counts both genomes by that reason."""
    _patched_combined(monkeypatch, placement_hash="", other_settings=3)

    assert ftc._handle_feature_table_build(_combined_tree_args(tmp_path), parser=None) == 1
    err = capsys.readouterr().err
    assert "2 published de novo genome(s) come from assembly runs that have not been placed" in err
    assert (
        "The table's de novo assembly processings have 3 other placement(s): under other"
        " settings, on another krepp build, or at another cap fraction. A placement at"
        " another cap fraction is read with --placement-cap-fraction." in err
    )
    assert (
        f"qiita-admin backfill assembly-placement --reference-idx 9"
        f" --cap-fraction {DEFAULT_CAP_FRACTION}" in err
    )
    assert not (tmp_path / "table.tree.parquet").exists()

    args = _combined_tree_args(tmp_path, tree_without_denovo_placement=True)
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    tips = _tree_tips(tmp_path / "table.tree.parquet")
    assert "qiita-900" not in tips and "qiita-901" not in tips
    tree = _manifest(tmp_path)["table"]["denovo"]["tree"]
    assert (
        tree["genomes_without_placement"],
        tree["genomes_with_no_current_placement"],
    ) == (
        2,
        2,
    )


def test_a_combined_tree_leaves_out_and_counts_a_stale_runs_genomes(monkeypatch, tmp_path):
    """Sample 1's run was placed over an earlier membership: qiita-900 is left out and
    counted by that reason, and the build goes on."""
    _patched_combined(monkeypatch, stale=[1])

    assert ftc._handle_feature_table_build(_combined_tree_args(tmp_path), parser=None) == 0
    tree = _manifest(tmp_path)["table"]["denovo"]["tree"]
    assert (tree["genomes_without_placement"], tree["genomes_in_stale_runs"]) == (2, 1)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        (
            {"tree": True, "tree_without_denovo_placement": True},
            "--tree-without-denovo-placement: only valid with",
        ),
        ({"tree": True, "placement_cap_fraction": 0.5}, "--placement-cap-fraction: only valid"),
        (
            {"denovo_alignment_idx": 4, "placement_cap_fraction": DEFAULT_CAP_FRACTION},
            "--placement-cap-fraction: only valid",
        ),
    ],
)
def test_the_placement_flags_are_refused_where_they_mean_nothing(
    monkeypatch, tmp_path, capsys, overrides, message
):
    rec = _patched_combined(monkeypatch)

    assert ftc._handle_feature_table_build(_namespace(tmp_path, **overrides), parser=None) == 1
    assert message in capsys.readouterr().err
    assert rec["placement_calls"] == []


def test_a_placement_of_a_genome_the_map_does_not_hold_stops_the_build(
    monkeypatch, tmp_path, capsys
):
    """The run's genomes changed between the genome-map read and the placement read;
    the tree would describe other genomes than the table. Control: the same build with
    the run's own genome placed succeeds (the test above)."""
    _patched_combined(monkeypatch, placements=[(1, 999, 0, 1.0, 0.05, 0.01, "aa11")])
    args = _combined_tree_args(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "did not hold when this build read it" in capsys.readouterr().err
    assert not (tmp_path / "table.tree.parquet").exists()


def test_placements_are_not_read_without_the_tree(monkeypatch, tmp_path):
    rec = _patched_combined(monkeypatch, placements=[(1, 900, 0, 1.0, 0.05, 0.01, "aa11")])
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["placement_calls"] == []
    assert "tree" not in _manifest(tmp_path)["table"]["denovo"]


def test_the_client_refuses_a_deprecated_denovo_run(monkeypatch, tmp_path, capsys):
    """The client driver applies the deprecation rule too, with the shared wording.

    `feature_table.denovo_alignment_processing_idx` states why neither driver may be
    the only one that checks. The score gate genuinely is server-only — `bin_quality`
    is un-mintable over HTTP — but lifecycle status is an ordinary read, so a table
    the CLI builds from a withdrawn assembly would be a divergence rather than a
    documented limit.
    """
    _patched_combined(monkeypatch)
    monkeypatch.setattr(
        ftc,
        "_fetch_processing",
        lambda *a, **k: {"status": "deprecated", "superseded_by": 3},
    )
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "deprecated" in err
    # The replacement is named, which is the whole point of reading the row.
    assert "assembly run 3 replaces it" in err
    assert f"pass {INCLUDE_DEPRECATED_FLAG}" in err
    # Nothing is written: the refusal is before any staging.
    assert not args.output.exists()


def test_a_deprecated_denovo_run_with_no_replacement_says_so_client_side(
    monkeypatch, tmp_path, capsys
):
    """`superseded_by` is optional on a deprecation, so the client gets the same
    distinct message the resolver does rather than a reference to run `None`."""
    _patched_combined(monkeypatch)
    monkeypatch.setattr(
        ftc,
        "_fetch_processing",
        lambda *a, **k: {"status": "deprecated", "superseded_by": None},
    )
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "records no replacement" in err
    assert "None" not in err


def test_a_combined_build_counts_each_read_on_one_arm(monkeypatch, tmp_path):
    """Read 2 is placed by BOTH arms and is counted once, on the de novo side.

    **The discriminator is the 1.0, not the genome.** Without precedence read 2 would
    sit in both arms, and `woltka_ogu` splits a read across the distinct genomes it
    sees — so it would come back as 0.5 against `qiita-900` and 0.5 against
    `GCF_200`, a plausible pair of numbers rather than an error. Asserting the whole
    value is what tells the two apart.

    Sample 2's read 9 is the second arm's own contribution, on the same
    content-addressed contig under its own genome: 1.0 there proves the map join
    carried `prep_sample_idx`, since the contig-only join would have split it too.
    """
    rec = _patched_combined(monkeypatch)
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["arm_tickets"] == [3, 4], "the reference arm first, then the de novo one"
    rows = _table_rows(args.output)
    assert ("QM1", "qiita-900", 1.0) in rows
    assert ("QM2", "qiita-901", 1.0) in rows


def test_a_combined_build_keys_the_map_and_the_lengths_by_sample(monkeypatch, tmp_path):
    """One map fetch and one lengths mint per cohort sample, both at the assembly run
    the de novo alignment's own params named — never a caller-supplied one. The
    lengths read the contig surface, which carries hash and length and no bytes."""
    rec = _patched_combined(monkeypatch)
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["denovo_mints"] == [(1, 11), (2, 11)]
    assert rec["denovo_lengths_samples"] == [1, 2]
    assert rec["denovo_lengths_table"] == "assembled_sequence"


def test_a_genome_below_the_checkm_gate_gives_its_reads_back_to_the_reference(
    monkeypatch, tmp_path
):
    """Prep_sample 1's genome scores below the default completeness floor, so read 2 is
    counted on the reference genome that also placed it, and prep_sample 2's genome, which
    passes, keeps its own read. Each mapped prep_sample's scores are read from the
    same run as its map."""
    rec = _patched_combined(monkeypatch, quality={900: (40.0, 1.0)})
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["denovo_mints"] == [(1, 11), (2, 11)]
    rows = _table_rows(args.output)
    assert not any(genome == "qiita-900" for _, genome, _ in rows)
    assert ("QM1", "GCF_200", 1.0) in rows
    assert ("QM2", "qiita-901", 1.0) in rows


def test_a_genome_with_no_checkm_row_refuses_the_build(monkeypatch, tmp_path, capsys):
    """Genome 900 has no `bin_quality` row: the client refuses with the server
    build's wording rather than letting the gate drop the genome unseen."""
    _patched_combined(monkeypatch, quality={900: None})
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "1 prep_sample(s) of assembly run 11 have MAG/LCG genomes with no usable" in err
    assert "[(1, 1)]" in err
    assert not args.output.exists()


def test_a_map_row_without_a_genome_refuses_the_build(monkeypatch, tmp_path, capsys):
    """A MAG/LCG contig whose lake row has no `genome_idx` (the lake not filled
    from Postgres) refuses the build and names the backfill."""
    unstamped = {1: [{**_DENOVO_MAP[1][0], "genome_idx": None}], 2: _DENOVO_MAP[2]}
    _patched_combined(monkeypatch, denovo_map=unstamped)
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "1 MAG/LCG contig(s) of prep_sample_idx=1, processing_idx=11 have no genome" in err
    assert "qiita-admin backfill lake-genome" in err


def test_the_checkm_bounds_are_flags_and_the_manifest_records_them(monkeypatch, tmp_path):
    """A lower floor admits the genome the default gate drops, and the manifest
    records the bounds the map was gated on."""
    _patched_combined(monkeypatch, quality={900: (40.0, 1.0)})
    args = _namespace(tmp_path, denovo_alignment_idx=4, min_completeness=30.0)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert ("QM1", "qiita-900", 1.0) in _table_rows(args.output)
    denovo = json.loads((tmp_path / "table.manifest.json").read_text())["table"]["denovo"]
    assert denovo["quality_gate"] == {"min_completeness": 30.0, "max_contamination": 10.0}


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"min_completeness": 60.0}, "without --denovo-alignment-idx"),
        ({"max_contamination": 5.0}, "without --denovo-alignment-idx"),
        ({"denovo_alignment_idx": 4, "min_completeness": 150.0}, "min_completeness"),
        ({"denovo_alignment_idx": 4, "max_contamination": float("nan")}, "max_contamination"),
    ],
)
def test_a_checkm_bound_that_gates_nothing_or_is_not_a_percentage_is_refused_first(
    monkeypatch, tmp_path, capsys, overrides, message
):
    """Refused from the flags alone, before any request: no fake is installed, so a
    request would fail on the network with a different message."""
    monkeypatch.setattr(ftc._common, "read_token", lambda: "token")
    args = _namespace(tmp_path, **overrides)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert message in capsys.readouterr().err


def test_a_sample_that_assembled_nothing_stays_reference_only(monkeypatch, tmp_path):
    """A 404 on that sample's map leaves it without a de novo arm: the build
    succeeds and the sample keeps its reference placement.

    Run at threshold 0 so breadth of coverage does not confound the point — at 1% it
    does, and that is the subject of the test below rather than of this one.
    """
    rec = _patched_combined(monkeypatch, denovo_map={1: _DENOVO_MAP[1]})
    args = _namespace(tmp_path, denovo_alignment_idx=4, coverage_threshold=0.0)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert [ps for ps, _ in rec["denovo_mints"]] == [1, 2], "both were asked; only one had a run"
    # **The de novo mint got only the assembled sample.** The real route refuses a
    # cohort member with no `alignment_sample` row, so passing the whole cohort here
    # 422s the entire build — turning the graceful path into a hard failure.
    assert rec["denovo_ticket_cohort"] == [1]
    rows = _table_rows(args.output)
    assert ("QM2", "GCF_200", 1.0) in rows, "sample 2 is still on the reference arm"
    assert not [r for r in rows if r[0] == "QM2" and r[1].startswith("qiita-")], (
        "and it has no de novo genome, having assembled nothing"
    )


def test_a_sample_with_no_run_is_never_asked_for_its_lengths(monkeypatch, tmp_path):
    """The lengths cohort comes from the STAGED MAP, not from the requested one: a
    sample whose map 404'd has no assembly run, and the DoGet mint for it would 404
    too. Asserted separately from the fallback above because it needs a threshold
    that actually opens the lengths streams."""
    rec = _patched_combined(monkeypatch, denovo_map={1: _DENOVO_MAP[1]})
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["denovo_lengths_samples"] == [1]


def test_the_reference_arm_can_lose_a_genome_to_the_coverage_filter(monkeypatch, tmp_path):
    """**The consequence of precedence that looks like a result, not an error.**

    G200 clears the 1% threshold in the reference-only build of this same fixture,
    on the two samples' extending intervals pooled (0.6% + 0.6%). The combined build
    gives sample 1's read to the de novo arm, so only sample 2's 0.6% is left and
    G200 drops out entirely — for BOTH samples, pooled scope keeping or dropping a
    genome cohort-wide.

    `test_a_pooled_build_writes_the_public_table_and_its_map` is the control: it is
    this fixture with no de novo arm, and G200 is in it twice.
    """
    _patched_combined(monkeypatch)
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert not [r for r in _table_rows(args.output) if r[1] == "GCF_200"]


def test_a_reference_alignment_cannot_be_passed_as_the_de_novo_arm(monkeypatch, tmp_path, capsys):
    """Passing the same alignment twice is refused on `params.subject`, by the rule
    the server-side resolver applies. Unchecked it is not an error: precedence would
    reconcile the reference arm against itself and empty it.

    The handler turns the ValueError into a non-zero exit and a message, as it does
    every other bad-flag refusal — so this asserts the exit code and the wording
    rather than the exception.
    """
    _patched_combined(monkeypatch)
    args = _namespace(tmp_path, denovo_alignment_idx=3)

    assert ftc._handle_feature_table_build(args, parser=None) != 0
    assert "not a de novo alignment" in capsys.readouterr().err


def test_the_circular_gate_is_refused_alongside_the_de_novo_arm(monkeypatch, tmp_path):
    """`--circular-gate` would re-judge both arms against thresholds their producers
    never aligned at — redundant for the de novo arm, which align_denovo already
    gated, and wrong for the reference arm, which align_sharded scored per record."""
    args = _namespace(tmp_path, denovo_alignment_idx=4, circular_gate=True)
    with pytest.raises(ValueError, match="without it"):
        ftc._gate_from_args(args)


def test_a_cohort_where_nothing_assembled_degrades_to_a_reference_only_build(
    monkeypatch, tmp_path, capsys
):
    """Every sample 404s on its map, so there is no second arm at all. The build must
    fall back to reference-only rather than sign an unscoped de novo ticket (which the
    mint refuses) or bind against a de novo slice nothing staged.

    The boundary case of the graceful path, and the one where "skip the samples the
    map did not name" leaves nothing to skip TO.
    """
    rec = _patched_combined(monkeypatch, denovo_map={})
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["arm_tickets"] == [3], "no de novo ticket was minted"
    assert rec["denovo_lengths_samples"] == []
    assert _table_rows(args.output) == [
        ("QM1", "GCF_100", 1.0),
        ("QM1", "GCF_200", 1.0),
        ("QM2", "GCF_200", 1.0),
    ], "the counts are the reference-only build's"
    # **But the bundle is not.** The table matching a reference-only build is exactly
    # why the request has to be recorded: without it a combined ask and a
    # reference-only ask leave no distinguishable trace, and the caller has no way to
    # tell a degraded build from the one they asked for.
    denovo = json.loads((tmp_path / "table.manifest.json").read_text())["table"]["denovo"]
    assert denovo == {
        "applied": False,
        "quality_gate": {"min_completeness": 50.0, "max_contamination": 10.0},
        "parts": [],
        "sample_part": {},
        "prep_samples_with_a_de_novo_arm": 0,
    }
    assert "reference-only table" in capsys.readouterr().err


def test_a_partly_assembled_cohort_says_how_many_samples_had_no_arm(monkeypatch, tmp_path, capsys):
    """A build where SOME samples degrade is the case a caller is least likely to
    notice: the table is populated, the exit code is 0, and the missing arm shows up
    only as counts that are lower than expected. Say it on stderr and record it."""
    _patched_combined(monkeypatch, denovo_map={1: _DENOVO_MAP[1]})
    args = _namespace(tmp_path, denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert "1 of 2 prep_sample(s) have no de novo arm" in capsys.readouterr().err
    denovo = json.loads((tmp_path / "table.manifest.json").read_text())["table"]["denovo"]
    assert denovo["applied"] is True
    # The de novo alignment by its own minted handle, never by an internal id.
    assert [part["export_processing_id"] for part in denovo["parts"]] == ["QP8"]
    assert denovo["sample_part"] == {"QM1": "QP8"}
    assert denovo["prep_samples_with_a_de_novo_arm"] == 1


def test_a_reference_only_build_records_no_denovo_block(monkeypatch, tmp_path):
    """The key is absent, not null: a build that never asked for a second arm should
    read exactly as it did before the arm existed."""
    _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert "denovo" not in json.loads((tmp_path / "table.manifest.json").read_text())["table"]


# ---------------------------------------------------------------------------
# A cohort across pools and a similarity group: one part per resolved alignment.
#
# Pool (4, 5) carries alignment 3 at mask 2; pool (6, 8) carries alignment 13 at
# mask 12, in alignment 3's group. Sample 1 resolves to 3 and sample 2 to 13, so the
# build reads each from its own alignment and unions the two before the analytic.
# The fixture's G200 is the discriminator: 0.6% in each sample, so it clears the 1%
# threshold only when coverage is pooled over BOTH parts.
# ---------------------------------------------------------------------------

_PARAMS_B = {**_PARAMS, "mask_idx": 12}
_DENOVO_PARAMS_B = {**_DENOVO_PARAMS, "mask_idx": 12, "processing_idx": 21}
_POOL_A, _POOL_B = (4, 5), (6, 8)


def _listed(alignment_idx: int, params: dict) -> dict:
    return {
        "alignment_idx": alignment_idx,
        "params": params,
        "params_hash": canonical_params_hash(params).hex(),
        "samples_completed": 1,
        "samples_total": 1,
    }


_TWO_POOL_RESOLVE = {
    "members": {("alignment", 3): {2: 13}},
    "groups": {("alignment", 3): [3, 13]},
}


def _patched_two_pools(
    monkeypatch,
    *,
    resolve=None,
    listings=None,
    denovo_map=None,
    alignment=None,
    overcounted=None,
    reshaped=None,
):
    """`_patched` over the two pools above, with an alignment ticket per alignment and
    the de novo seams keyed by `(prep_sample_idx, processing_idx)`. Records each
    alignment ticket's cohort in `tickets`, the cohort reads in `cohort_reads`, and the
    de novo maps fetched in `denovo_maps`."""
    rec = _patched(
        monkeypatch,
        feature_handles={100: "GCF_100", 200: "GCF_200", 900: "qiita-900", 901: "qiita-901"},
        resolve=_TWO_POOL_RESOLVE if resolve is None else resolve,
    )
    listings = (
        {
            _POOL_A: {"alignments": [_listed(3, _PARAMS), _listed(4, _DENOVO_PARAMS)]},
            _POOL_B: {"alignments": [_listed(13, _PARAMS_B), _listed(14, _DENOVO_PARAMS_B)]},
        }
        if listings is None
        else listings
    )
    monkeypatch.setattr(
        ftc,
        "_fetch_pool_alignments",
        lambda b, t, *, sequencing_run_idx, sequenced_pool_idx: listings[
            (sequencing_run_idx, sequenced_pool_idx)
        ],
    )
    completed = {(_POOL_A, 3): [1], (_POOL_B, 13): [2]}
    rec["cohort_reads"] = []

    def _cohort(
        b,
        t,
        *,
        sequencing_run_idx,
        sequenced_pool_idx,
        alignment_idx,
        include_deprecated=False,
        include_deprecated_upstream=False,
        as_of_event=None,
    ):
        pool = (sequencing_run_idx, sequenced_pool_idx)
        rec["cohort_reads"].append((pool, alignment_idx))
        return {"prep_sample_idx": completed.get((pool, alignment_idx), [])}

    monkeypatch.setattr(ftc, "_fetch_alignment_cohort", _cohort)

    rec["tickets"] = {}
    rec["events"] = []
    columns_of: dict[int, list[str]] = {}

    def _ticket(
        b,
        t,
        *,
        alignment_idx,
        prep_sample_idx,
        columns,
        include_deprecated=False,
        include_deprecated_upstream=False,
        as_of_event=None,
        upstreams_read=None,
        exact=False,
    ):
        rec["tickets"][alignment_idx] = list(prep_sample_idx)
        rec["events"].append(("minted", alignment_idx))
        columns_of[alignment_idx] = list(columns)
        return f"alignment-{alignment_idx}".encode()

    monkeypatch.setattr(ftc, "_create_alignment_doget_ticket", _ticket)

    the_map = (
        {(1, 11): _DENOVO_MAP[1], (2, 21): _DENOVO_MAP[2]} if denovo_map is None else denovo_map
    )
    rec["denovo_maps"] = []

    genome_readers = fake_assembly_genome_reads(
        monkeypatch, ftc, the_map, lambda g: _PASSING_SCORES, record=rec["denovo_maps"]
    )
    rec["denovo_lengths"] = []

    def _assembly_ticket(base_url, token, *, prep_sample_idx, processing_idx, table):
        rec["denovo_lengths"].append((prep_sample_idx, processing_idx))
        return _DENOVO_LENGTHS_TICKET

    monkeypatch.setattr(ftc, "_create_assembly_run_doget_ticket", _assembly_ticket)

    def _slice(alignment_idx, rows):
        def reader():
            inner = _alignment_reader(
                columns_of[alignment_idx],
                [r for r in rows if r[0] in rec["tickets"][alignment_idx]],
            )

            def batches():
                yield from inner
                rec["events"].append(("drained", alignment_idx))

            return pa.RecordBatchReader.from_batches(inner.schema, batches())

        # The fake's `count_doget` answer, counted without draining a reader: a drain
        # here would record a "drained" event at count time, before the real one.
        reader.count = lambda: sum(r[0] in rec["tickets"][alignment_idx] for r in rows)
        return reader

    rows = _ALIGNMENT if alignment is None else alignment
    readers = {
        b"alignment-3": _slice(3, rows),
        b"alignment-13": _slice(13, rows),
        b"alignment-4": _slice(4, _DENOVO_ALIGNMENT),
        b"alignment-14": _slice(14, _DENOVO_ALIGNMENT),
        _LENGTHS_TICKET: _lengths_reader,
        _DENOVO_LENGTHS_TICKET: lambda: _lengths_reader_rows(_DENOVO_LENGTHS),
        **genome_readers,
        **rec["genome_map_readers"],
    }
    if overcounted is not None:
        # The data plane counts one row more than this ticket's stream delivers.
        short = readers[overcounted]
        counted = short.count

        def overcount():
            return counted() + 1

        def factory():
            return short()

        factory.count = overcount
        readers[overcounted] = factory
    if reshaped is not None:
        # This ticket's stream carries its columns under other names.
        original = readers[reshaped]

        def renamed():
            inner = original()
            names = [f"renamed_{n}" for n in inner.schema.names]
            schema = pa.schema([f.with_name(n) for f, n in zip(inner.schema, names, strict=True)])
            return pa.RecordBatchReader.from_batches(
                schema, (batch.rename_columns(names) for batch in inner)
            )

        renamed.count = original.count
        readers[reshaped] = renamed
    monkeypatch.setattr("pyarrow.flight.FlightClient", lambda url: _FakeFlightClient(url, readers))
    return rec


def _two_pool_args(tmp_path, **overrides) -> argparse.Namespace:
    return _namespace(
        tmp_path,
        sequencing_run_idx=[_POOL_A[0], _POOL_B[0]],
        sequenced_pool_idx=[_POOL_A[1], _POOL_B[1]],
        **overrides,
    )


def test_a_cohort_across_pools_is_read_per_part_and_pooled_once(monkeypatch, tmp_path):
    """Each sample is read from the alignment it resolved to, and the two parts are one
    cohort to the analytic: G200 (0.6% per sample) survives the 1% threshold only
    because coverage is pooled over both parts."""
    rec = _patched_two_pools(monkeypatch)
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["tickets"] == {3: [1], 13: [2]}
    assert _table_rows(args.output) == [
        ("QM1", "GCF_100", 1.0),
        ("QM1", "GCF_200", 1.0),
        ("QM2", "GCF_200", 1.0),
    ]
    # Resolved against the alignment named, over the whole cohort.
    assert ("alignment", 3, [1, 2]) in rec["resolve_calls"]
    # Each part's processing handle is minted with that part's own samples.
    assert rec["processing_minted"] == {3: [1], 13: [2]}
    assert all(client.closed for client in _FakeFlightClient.instances)


def test_each_parts_ticket_is_minted_after_the_part_before_it_drained(monkeypatch, tmp_path):
    """A signed ticket expires, so part 2's is minted only once part 1's stream has
    drained, not when the build starts; the same for the de novo arm's parts."""
    rec = _patched_two_pools(monkeypatch, resolve=_TWO_POOL_DENOVO_RESOLVE)
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["events"] == [
        ("minted", 3),
        ("drained", 3),
        ("minted", 13),
        ("drained", 13),
        ("minted", 4),
        ("drained", 4),
        ("minted", 14),
        ("drained", 14),
    ]


@pytest.mark.parametrize(("cigar", "refused"), [("60=", False), ("60M", True)])
def test_the_gate_diagnostics_run_per_part(monkeypatch, tmp_path, capsys, cigar, refused):
    """Part 13's only row carries a legacy `M` CIGAR, which no identity gate can score.
    Over the union of parts, part 3's scorable rows would clear the gate and part 13's
    row would be dropped without a refusal; per part, part 13 is refused by name."""
    alignment = [*_ALIGNMENT[:2], (2, 3, 20, 0, 60, 120, cigar)]
    _patched_two_pools(monkeypatch, alignment=alignment)
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], min_identity=0.9)

    assert ftc._handle_feature_table_build(args, parser=None) == (1 if refused else 0)
    err = capsys.readouterr().err
    if refused:
        assert "alignment 13 (1 prep_sample(s) of the cohort)" in err
        assert "can be scored for sequence identity" in err
        assert not args.output.exists()
    else:
        assert "alignment 13" not in err


def test_an_omitted_cohort_spans_every_alignment_of_the_group_in_every_pool(monkeypatch, tmp_path):
    """Without --prep-sample-idx the cohort is the named pools' samples completed for
    any member of the anchor's group: the anchor's own first (to learn the group), then
    each other member listed over a pool."""
    rec = _patched_two_pools(monkeypatch)
    args = _two_pool_args(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["cohort_reads"] == [(_POOL_A, 3), (_POOL_B, 13)]
    assert rec["tickets"] == {3: [1], 13: [2]}


def test_a_single_pool_build_is_one_part(monkeypatch, tmp_path):
    """No output-equivalence verdicts: the group is the alignment alone, so the build is the one it
    was before parts existed — one cohort read, one ticket, one processing handle."""
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["ticket_cohort"] == [1, 2]
    assert rec["processing_minted"] == {3: [1, 2]}
    assert [call[:2] for call in rec["resolve_calls"]] == [("alignment", 3), ("alignment", 3)]
    streamed = [t for client in _FakeFlightClient.instances for t in client.tickets]
    assert streamed.count(_ALIGNMENT_TICKET) == 1


def _resolve_answer(definition_idx, group, samples):
    return {
        "definition_kind": "alignment",
        "definition_idx": definition_idx,
        "group": group,
        "decisions": DECISIONS,
        "samples": [
            {
                **_UNRESOLVED,
                "prep_sample_idx": s,
                "definition_kind": "alignment",
                "state": "processed",
                "definition_idx": definition_idx,
            }
            for s in samples
        ],
    }


def test_a_cohort_over_the_resolve_cap_is_resolved_in_chunks(monkeypatch):
    """Each request carries at most the route's cap; the answers' samples are joined
    in order, under the one group they all name."""
    monkeypatch.setattr(ftc, "_RESOLVE_CHUNK", 2)
    sent: list[list[int]] = []

    def call(method, base_url, token, path, json):
        sent.append(json["prep_sample_idx"])
        return _resolve_answer(3, [3, 13], json["prep_sample_idx"])

    monkeypatch.setattr(ftc._common, "call", call)
    answer = ftc._resolve_definition_group(
        "http://cp",
        "t",
        kind=DefinitionKind.ALIGNMENT,
        definition_idx=3,
        prep_sample_idx=[5, 1, 4, 2, 3],
    )
    assert sent == [[1, 2], [3, 4], [5]]
    assert [s.prep_sample_idx for s in answer.samples] == [1, 2, 3, 4, 5]
    assert answer.group == [3, 13]


def test_a_group_that_changes_between_resolve_chunks_is_refused(monkeypatch):
    monkeypatch.setattr(ftc, "_RESOLVE_CHUNK", 2)
    groups = iter([[3, 13], [3]])

    def call(method, base_url, token, path, json):
        return _resolve_answer(3, next(groups), json["prep_sample_idx"])

    monkeypatch.setattr(ftc._common, "call", call)
    with pytest.raises(RuntimeError, match="changed while its 3 prep_samples were resolved"):
        ftc._resolve_definition_group(
            "http://cp",
            "t",
            kind=DefinitionKind.ALIGNMENT,
            definition_idx=3,
            prep_sample_idx=[1, 2, 3],
        )


def test_the_manifest_records_the_decisions_and_the_build_reads_one_decision_set(
    monkeypatch, tmp_path
):
    """Without --as-of-event the anchor resolves under the current decisions, and its
    decision set is sent with the DoGet; the manifest records the anchor's block."""
    rec = _patched(monkeypatch)
    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 0
    assert rec["resolve_as_of"][-1] is None
    assert set(rec["doget_as_of"]) == {DECISIONS["decision_set"]}
    assert _manifest(tmp_path)["decisions"] == DECISIONS


def test_as_of_event_reaches_every_resolve_and_doget_and_the_manifest(monkeypatch, tmp_path):
    token = "sha256:" + "8" * 64
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path)
    args.as_of_event = token
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert set(rec["resolve_as_of"]) == {token}
    assert set(rec["listing_as_of"]) == {token}
    assert set(rec["doget_as_of"]) == {DECISIONS["decision_set"]}
    assert _manifest(tmp_path)["decisions"] == {**DECISIONS, "as_of": True}


def test_later_resolve_chunks_are_pinned_to_the_first_chunks_decision_set(monkeypatch):
    monkeypatch.setattr(ftc, "_RESOLVE_CHUNK", 2)
    sent: list = []

    def call(method, base_url, token, path, json):
        sent.append(json.get("as_of_event"))
        return _resolve_answer(3, [3], json["prep_sample_idx"])

    monkeypatch.setattr(ftc._common, "call", call)
    ftc._resolve_definition_group(
        "http://cp", "t", kind=DefinitionKind.ALIGNMENT, definition_idx=3, prep_sample_idx=[1, 2, 3]
    )
    assert sent == [None, DECISIONS["decision_set"]]


def test_the_manifest_records_its_schema_version(monkeypatch, tmp_path):
    _patched(monkeypatch)
    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 0
    manifest = _manifest(tmp_path)
    assert manifest["schema_version"] == ftc.MANIFEST_SCHEMA_VERSION == 2
    assert "parts" in manifest["processing"]


def test_the_manifest_has_a_handle_per_part_and_maps_each_sample_to_its_part(monkeypatch, tmp_path):
    _patched_two_pools(monkeypatch)
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    processing = _manifest(tmp_path)["processing"]
    assert processing["parts"] == [
        {
            "export_processing_id": "QP7",
            "params_hash": canonical_params_hash(_PARAMS).hex(),
            "aligner": "minimap2",
        },
        {
            "export_processing_id": "QP17",
            "params_hash": canonical_params_hash(_PARAMS_B).hex(),
            "aligner": "minimap2",
        },
    ]
    assert processing["sample_part"] == {"QM1": "QP7", "QM2": "QP17"}
    assert processing["reference"]["name"] == "gg2"


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        (
            {
                "state": "incomplete",
                "reason": "in_progress",
                "definition_idx": 13,
                "work_ticket_idx": 55,
            },
            "prep_sample 2: incomplete (in_progress), alignment 13, work_ticket 55",
        ),
        (
            {"state": "not_processed", "reason": "no_run"},
            "prep_sample 2: not_processed (no_run)",
        ),
        (
            {
                "state": "incomplete",
                "reason": "upstream_moved",
                "definition_idx": 3,
                "upstream_kind": "mask",
                "upstream_definition_idx": 12,
            },
            "prep_sample 2: incomplete (upstream_moved), alignment 3, upstream mask 12",
        ),
    ],
    ids=["incomplete", "not-processed", "upstream-moved"],
)
def test_a_sample_not_processed_in_the_group_stops_the_build(
    monkeypatch, tmp_path, capsys, entry, expected
):
    """A cohort named with --prep-sample-idx is refused rather than narrowed, saying
    which prep_samples and why, before anything streams or is minted."""
    rec = _patched_two_pools(
        monkeypatch,
        resolve={**_TWO_POOL_RESOLVE, "unprocessed": {("alignment", 3): {2: entry}}},
    )
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "1 prep_sample(s) of the cohort are not processed in the group of alignment 3" in err
    assert expected in err
    assert "--prep-sample-idx" in err
    assert not _FakeFlightClient.instances
    assert "minted_cohort" not in rec and "processing_cohort" not in rec
    assert not list(tmp_path.iterdir())


_FAILED = {"state": "incomplete", "reason": "failed", "definition_idx": 3, "work_ticket_idx": 55}


def test_an_omitted_cohort_leaves_out_unprocessed_samples_and_records_them(
    monkeypatch, tmp_path, capsys
):
    """Without --prep-sample-idx, a prep_sample that is not processed is left out: listed
    on stderr with its state and reason, and recorded in the manifest by its export_id."""
    rec = _patched(monkeypatch, resolve={"unprocessed": {("alignment", 3): {2: _FAILED}}})
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["ticket_cohort"] == [1]
    assert _table_rows(args.output) == [("QM1", "GCF_100", 1.0)]
    err = capsys.readouterr().err
    assert "1 of 2 prep_sample(s) are left out" in err
    assert "prep_sample 2: incomplete (failed), alignment 3, work_ticket 55" in err
    table = _manifest(tmp_path)["table"]
    assert table["cohort"] == ["QM1"]
    assert table["left_out"] == [
        {
            "export_id": "QM2",
            "biosample_accession": None,
            "biosample_export_entity_id": None,
            "state": "incomplete",
            "reason": "failed",
        }
    ]


def test_an_omitted_cohort_with_nothing_processed_is_refused(monkeypatch, tmp_path, capsys):
    rec = _patched(
        monkeypatch,
        resolve={
            "unprocessed": {
                ("alignment", 3): {
                    1: {"state": "not_processed", "reason": "withdrawn", "definition_idx": 3},
                    2: _FAILED,
                }
            }
        },
    )
    args = _namespace(tmp_path)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "none of the 2 prep_sample(s) of the cohort is processed" in err
    assert "prep_sample 1: not_processed (withdrawn), alignment 3" in err
    assert "minted_cohort" not in rec and "processing_cohort" not in rec
    assert not _FakeFlightClient.instances
    assert not list(tmp_path.iterdir())


def test_a_named_cohort_records_nothing_left_out(monkeypatch, tmp_path):
    _patched(monkeypatch)
    args = _namespace(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert _manifest(tmp_path)["table"]["left_out"] == []


def test_a_part_over_no_named_pool_is_refused_with_the_flags_to_add(monkeypatch, tmp_path, capsys):
    """The part's params come from a pool listing; an alignment over none of the named
    pools cannot be checked, so the build says which pool flags are missing."""
    _patched_two_pools(monkeypatch)
    args = _namespace(tmp_path, prep_sample_idx=[1, 2])  # pool (4, 5) only

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "resolve to alignment 13, which is not over any pool named" in err
    assert not _FakeFlightClient.instances


def test_a_part_against_another_reference_is_refused(monkeypatch, tmp_path, capsys):
    other = {**_PARAMS_B, "reference_idx": 10}
    _patched_two_pools(
        monkeypatch,
        listings={
            _POOL_A: {"alignments": [_listed(3, _PARAMS)]},
            _POOL_B: {"alignments": [_listed(13, other)]},
        },
    )
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "ran against reference 10" in capsys.readouterr().err
    assert not _FakeFlightClient.instances


def test_unpaired_pool_flags_are_refused(monkeypatch, tmp_path, capsys):
    _patched(monkeypatch)
    args = _namespace(tmp_path, sequencing_run_idx=[4, 6], sequenced_pool_idx=[5])

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "paired in the order given" in capsys.readouterr().err


def test_parser_pairs_repeated_pool_flags():
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(
        _build_argv(sequencing_run_idx=["4", "6"], sequenced_pool_idx=["5", "8"])
    )
    assert ftc._pools(args) == [(4, 5), (6, 8)]
    single = _build_parser().parse_args(_build_argv())
    assert ftc._pools(single) == [(4, 5)]


# The de novo arm across parts: sample 1's de novo alignment is 4 (mask 2, assembly
# run 11) and sample 2's is 14 (mask 12, assembly run 21), each read with its own run.
_TWO_POOL_DENOVO_RESOLVE = {
    "members": {("alignment", 3): {2: 13}, ("alignment", 4): {2: 14}},
    "groups": {("alignment", 3): [3, 13], ("alignment", 4): [4, 14]},
}


def test_a_combined_build_across_parts_reads_each_sample_from_its_own_arm(monkeypatch, tmp_path):
    rec = _patched_two_pools(monkeypatch, resolve=_TWO_POOL_DENOVO_RESOLVE)
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["denovo_maps"] == [(1, 11), (2, 21)]
    assert rec["denovo_lengths"] == [(1, 11), (2, 21)]
    assert rec["tickets"] == {3: [1], 13: [2], 4: [1], 14: [2]}
    rows = _table_rows(args.output)
    assert ("QM1", "qiita-900", 1.0) in rows
    assert ("QM2", "qiita-901", 1.0) in rows
    denovo = _manifest(tmp_path)["table"]["denovo"]
    assert [p["export_processing_id"] for p in denovo["parts"]] == ["QP8", "QP18"]
    assert denovo["sample_part"] == {"QM1": "QP8", "QM2": "QP18"}
    assert denovo["applied"] is True


@pytest.mark.parametrize(("mask_group", "accepted"), [([2, 12], True), ([2], False)])
def test_named_arms_on_masks_of_one_group_are_accepted_only_within_it(
    monkeypatch, tmp_path, capsys, mask_group, accepted
):
    """The caller names reference alignment 3 (mask 2) and de novo alignment 14 (mask
    12). Each prep_sample resolves to a pair on one mask: 1 to 3 and 4 (mask 2), 2 to
    13 and 14 (mask 12). The named pair is admissible exactly when mask 12 is in mask
    2's group, which the build reads with a resolve of kind mask."""
    rec = _patched_two_pools(
        monkeypatch,
        resolve={
            "members": {("alignment", 3): {2: 13}, ("alignment", 14): {1: 4}},
            "groups": {
                ("alignment", 3): [3, 13],
                ("alignment", 14): [4, 14],
                ("mask", 2): mask_group,
            },
        },
    )
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=14)

    assert ftc._handle_feature_table_build(args, parser=None) == (0 if accepted else 1)
    assert ("mask", 2, [1, 2]) in rec["resolve_calls"]
    if accepted:
        assert (rec["tickets"][4], rec["tickets"][14]) == ([1], [2])
    else:
        assert "not in the mask group" in capsys.readouterr().err
        assert not _FakeFlightClient.instances


def test_a_prep_samples_two_arms_on_different_masks_are_refused(monkeypatch, tmp_path, capsys):
    """Prep_sample 2 resolves to reference alignment 13 (mask 12) but de novo alignment 4
    (mask 2). One snapshot cannot answer that, since both arms' masks are where the
    prep_sample's mask resolves; two resolves can, when a mask run lands between them.
    The pair is compared exactly, so the build refuses it, though masks 2 and 12 are
    one group."""
    _patched_two_pools(
        monkeypatch,
        resolve={
            "members": {("alignment", 3): {2: 13}},
            "groups": {("alignment", 3): [3, 13], ("alignment", 4): [4, 14], ("mask", 2): [2, 12]},
        },
        denovo_map={(1, 11): _DENOVO_MAP[1], (2, 11): _DENOVO_MAP[2]},
    )
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    assert "both arms must read the same masked pass-set" in capsys.readouterr().err
    assert not _FakeFlightClient.instances


def test_only_assembly_runs_a_prep_sample_reads_are_checked_for_deprecation(
    monkeypatch, tmp_path, capsys
):
    """De novo alignments 4 (assembly run 11) and 14 (run 21) are on mask 2, grouped by
    derivation, and every prep_sample reads its reference arm from alignment 3. Run 11
    is deprecated, which a run grouped only by derivation can be. When every
    prep_sample resolves to 14, nothing reads run 11 and the build goes through though
    4 is the one named; once a prep_sample resolves to 4, the build refuses."""
    deprecated = {11}

    def processing(base_url, token, *, processing_idx):
        status = "deprecated" if processing_idx in deprecated else "active"
        return {"status": status, "superseded_by": None}

    for members, refused in (({1: 14, 2: 14}, False), ({2: 14}, True)):
        _patched_two_pools(
            monkeypatch,
            resolve={
                "members": {("alignment", 4): members},
                "groups": {
                    ("alignment", 3): [3, 13],
                    ("alignment", 4): [4, 14],
                    ("mask", 2): [2, 12],
                },
            },
            denovo_map={(1, 21): _DENOVO_MAP[1], (1, 11): _DENOVO_MAP[1], (2, 21): _DENOVO_MAP[2]},
            listings={
                _POOL_A: {"alignments": [_listed(3, _PARAMS), _listed(4, _DENOVO_PARAMS)]},
                _POOL_B: {
                    "alignments": [
                        _listed(13, _PARAMS_B),
                        _listed(14, {**_DENOVO_PARAMS_B, "mask_idx": 2}),
                    ]
                },
            },
        )
        monkeypatch.setattr(ftc, "_fetch_processing", processing)
        output = tmp_path / f"refused-{refused}.parquet"
        args = _two_pool_args(
            tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4, output=output
        )
        assert ftc._handle_feature_table_build(args, parser=None) == (1 if refused else 0)
        err = capsys.readouterr().err
        assert ("assembly run 11" in err) is refused, err


def test_an_incomplete_de_novo_sample_stops_the_build(monkeypatch, tmp_path, capsys):
    """An unfinished de novo run is refused like an unfinished reference one; only a
    sample with no de novo run at all is reference-only."""
    _patched_two_pools(
        monkeypatch,
        resolve={
            **_TWO_POOL_DENOVO_RESOLVE,
            "unprocessed": {
                ("alignment", 4): {
                    2: {"state": "incomplete", "reason": "failed", "definition_idx": 14}
                }
            },
        },
    )
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "not processed in the group of de novo alignment 4" in err
    assert "prep_sample 2: incomplete (failed), alignment 14" in err


@pytest.mark.parametrize(
    "entry",
    [
        {"state": "not_processed", "reason": "no_run"},
        {"state": "not_processed", "reason": "no_data", "definition_idx": 14},
    ],
    ids=["no-run", "assembled-nothing"],
)
def test_a_sample_with_no_de_novo_run_is_reference_only(monkeypatch, tmp_path, capsys, entry):
    rec = _patched_two_pools(
        monkeypatch,
        resolve={
            **_TWO_POOL_DENOVO_RESOLVE,
            "unprocessed": {("alignment", 4): {2: entry}},
        },
    )
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["denovo_maps"] == [(1, 11)]
    assert rec["tickets"][4] == [1] and 14 not in rec["tickets"]
    assert "1 of 2 prep_sample(s) have no de novo arm" in capsys.readouterr().err


def test_no_internal_identifier_appears_in_a_multi_part_combined_manifest(monkeypatch, tmp_path):
    _patched_two_pools(monkeypatch, resolve=_TWO_POOL_DENOVO_RESOLVE)
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    keys: set[str] = set()
    strings: set[str] = set()
    _walk(_manifest(tmp_path), keys=keys, strings=strings)
    assert not [key for key in keys if "idx" in key]
    assert not [value for value in strings if "idx" in value]
    assert "params" not in keys and "mask" not in json.dumps(_manifest(tmp_path))


# ---------------------------------------------------------------------------
# A deprecated --alignment-idx: refused without --include-deprecated, read alone with it
# ---------------------------------------------------------------------------


def _deprecated_listing(monkeypatch, rec) -> None:
    body = {
        "alignments": [
            {
                **_ALIGNMENTS_BODY["alignments"][0],
                "status": "deprecated",
                "deprecation_reason": "aligner build was wrong",
            }
        ]
    }

    def _alignments(*args, **kwargs):
        rec["alignments_fetched"] = True
        return body

    monkeypatch.setattr(ftc, "_fetch_pool_alignments", _alignments)


def test_a_deprecated_alignment_is_refused_without_the_flag(monkeypatch, tmp_path, capsys):
    rec = _patched(monkeypatch)
    _deprecated_listing(monkeypatch, rec)

    assert ftc._handle_feature_table_build(_namespace(tmp_path), parser=None) == 1
    err = capsys.readouterr().err
    # The same message as the routes' 409 (`deprecated_read`), so both name one flag.
    assert deprecated_read_refusal("alignment", 3, "aligner build was wrong") in err
    assert INCLUDE_DEPRECATED_FLAG in err
    assert rec["resolve_calls"] == []


def test_a_deprecated_alignment_is_read_alone_and_marked_with_the_flag(
    monkeypatch, tmp_path, capsys
):
    """No group resolve for the anchor: one part over the cohort the cohort route lists,
    every request carries the flag, and the manifest marks the part."""
    rec = _patched(monkeypatch)
    _deprecated_listing(monkeypatch, rec)

    args = _namespace(tmp_path, include_deprecated=True)
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert rec["resolve_calls"] == []
    assert rec["ticket_cohort"] == [1, 2]
    assert rec["processing_minted"] == {3: [1, 2]}
    assert {flag for _, _, flag in rec["flags"]} == {True}
    [part] = _manifest(tmp_path)["processing"]["parts"]
    assert (part["deprecated"], part["deprecation_reason"]) == (True, "aligner build was wrong")
    assert "alignment 3 is deprecated (aligner build was wrong)" in capsys.readouterr().err


def test_the_flag_changes_nothing_for_an_active_alignment(monkeypatch, tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    plain_rec = _patched(monkeypatch)
    assert ftc._handle_feature_table_build(_namespace(tmp_path / "a"), parser=None) == 0
    plain = _manifest(tmp_path / "a")
    flagged_rec = _patched(monkeypatch)
    args = _namespace(tmp_path / "b", include_deprecated=True)
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert [c[:2] for c in flagged_rec["resolve_calls"]] == [
        c[:2] for c in plain_rec["resolve_calls"]
    ]
    assert _manifest(tmp_path / "b")["processing"] == plain["processing"]
    assert "deprecated" not in _manifest(tmp_path / "b")["processing"]["parts"][0]


def test_a_deprecated_denovo_alignment_is_read_alone_with_the_flag(monkeypatch, tmp_path, capsys):
    """The de novo arm is alignment 4 alone: the prep_samples the cohort route lists
    completed under it have its arm (here 1), the rest stay reference-only, and its
    manifest part is marked."""
    deprecated_4 = {
        **_listed(4, _DENOVO_PARAMS),
        "status": "deprecated",
        "deprecation_reason": "contigs were misassembled",
    }
    rec = _patched_two_pools(
        monkeypatch,
        resolve=_TWO_POOL_DENOVO_RESOLVE,
        listings={
            _POOL_A: {"alignments": [_listed(3, _PARAMS), deprecated_4]},
            _POOL_B: {"alignments": [_listed(13, _PARAMS_B), _listed(14, _DENOVO_PARAMS_B)]},
        },
    )
    completed = {(_POOL_A, 3): [1], (_POOL_B, 13): [2], (_POOL_A, 4): [1]}
    flags = []

    def _cohort(
        b,
        t,
        *,
        sequencing_run_idx,
        sequenced_pool_idx,
        alignment_idx,
        include_deprecated=False,
        include_deprecated_upstream=False,
        as_of_event=None,
    ):
        flags.append((alignment_idx, include_deprecated))
        return {
            "prep_sample_idx": completed.get(
                ((sequencing_run_idx, sequenced_pool_idx), alignment_idx), []
            )
        }

    monkeypatch.setattr(ftc, "_fetch_alignment_cohort", _cohort)
    args = _two_pool_args(
        tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4, include_deprecated=True
    )

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert ("alignment", 4) not in {c[:2] for c in rec["resolve_calls"]}
    assert (4, True) in flags
    assert rec["tickets"][4] == [1] and 14 not in rec["tickets"]
    [part] = _manifest(tmp_path)["table"]["denovo"]["parts"]
    assert (part["deprecated"], part["deprecation_reason"]) == (True, "contigs were misassembled")
    assert "alignment 4 is deprecated (contigs were misassembled)" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# A deprecated assembly run, and deprecated upstreams
# ---------------------------------------------------------------------------


def test_a_deprecated_denovo_run_is_read_with_the_flag(monkeypatch, tmp_path):
    """--include-deprecated reads an active de novo alignment's deprecated assembly
    run: the de novo resolve carries `include_deprecated` alone, which admits a
    deprecated assembly run and not a deprecated mask
    (`admitted_deprecated_upstream_kinds`), so a de novo alignment whose mask is also
    deprecated is resolved `upstream_deprecated` and refused before any read."""
    rec = _patched_combined(monkeypatch)
    monkeypatch.setattr(
        ftc,
        "_fetch_processing",
        lambda *a, **k: {"status": "deprecated", "superseded_by": 3},
    )
    args = _namespace(tmp_path, denovo_alignment_idx=4, include_deprecated=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert (4, True, False) in rec["resolve_flags"]
    assert (3, False, False) in rec["resolve_flags"]


def test_the_upstream_flag_reaches_every_request(monkeypatch, tmp_path):
    rec = _patched(monkeypatch)
    args = _namespace(tmp_path, include_deprecated_upstream=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert {flag for _, flag in rec["resolve_upstream"]} == {True}


_UPSTREAM = {
    "definition_kind": "mask",
    "definition_idx": 6,
    "params_hash": "ab" * 32,
    "deprecation_reason": "host reference was wrong",
}


def test_the_doget_records_and_reports_the_deprecated_upstreams_it_read(monkeypatch, capsys):
    sent = {}

    def _call(method, base_url, token, path, json=None, **kwargs):
        sent["json"] = json
        return {"ticket": "dGlja2V0", "deprecated_upstreams": [_UPSTREAM]}

    monkeypatch.setattr(ftc._common, "call", _call)
    seen: dict[int, list] = {}
    for _ in range(2):
        ftc._create_alignment_doget_ticket(
            "http://cp",
            "tok",
            alignment_idx=3,
            prep_sample_idx=[1],
            columns=("prep_sample_idx",),
            include_deprecated_upstream=True,
            upstreams_read=seen,
        )
    assert sent["json"]["include_deprecated_upstream"] is True
    assert seen == {3: [_UPSTREAM]}
    err = capsys.readouterr().err
    assert err.count("alignment 3 reads mask 6, which is deprecated") == 1
    assert INCLUDE_DEPRECATED_UPSTREAM_FLAG in err

    part = ftc._Part(3, {"params_hash": "cd" * 32, "params": {"aligner": "minimap2"}}, (1,))
    record = ftc._manifest_parts(
        [part], {3: "QP7"}, [{"prep_sample_idx": 1, "export_id": "QM1"}], seen
    )
    assert record["parts"][0]["deprecated_upstreams"] == [
        {"kind": "mask", "params_hash": "ab" * 32, "deprecation_reason": "host reference was wrong"}
    ]
    assert "idx" not in json.dumps(record["parts"])


def test_a_deprecated_alignments_default_cohort_records_what_it_left_out(
    monkeypatch, tmp_path, capsys
):
    """The cohort route leaves a prep_sample whose mask run is withdrawn out of a
    deprecated alignment's exact cohort; the build succeeds over the rest and records it
    in `table.left_out` by its biosample's accession and QB handle, with no `_idx`; an
    unaccessioned biosample is named on stderr by its QB handle."""
    rec = _patched(monkeypatch)
    _deprecated_listing(monkeypatch, rec)
    monkeypatch.setattr(
        ftc,
        "_fetch_alignment_cohort",
        lambda *a, **k: {
            "prep_sample_idx": [1, 2],
            "left_out": [
                {
                    "prep_sample_idx": 5,
                    "biosample_accession": "SAMEA5",
                    "biosample_export_entity_id": "QB5",
                    "state": "not_processed",
                    "reason": "upstream_withdrawn",
                },
                {
                    "prep_sample_idx": 6,
                    "biosample_accession": None,
                    "biosample_export_entity_id": "QB6",
                    "state": "incomplete",
                    "reason": "failed",
                },
            ],
        },
    )
    args = _namespace(tmp_path, include_deprecated=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    table = _manifest(tmp_path)["table"]
    assert "left_out_by_accession" not in table
    assert table["left_out"] == [
        {
            "export_id": None,
            "biosample_accession": None,
            "biosample_export_entity_id": "QB6",
            "state": "incomplete",
            "reason": "failed",
        },
        {
            "export_id": None,
            "biosample_accession": "SAMEA5",
            "biosample_export_entity_id": "QB5",
            "state": "not_processed",
            "reason": "upstream_withdrawn",
        },
    ]
    assert "idx" not in json.dumps(table["left_out"])
    err = capsys.readouterr().err
    assert "SAMEA5: not_processed (upstream_withdrawn)" in err
    assert "QB6: incomplete (failed)" in err and "None:" not in err


def test_a_deprecated_denovo_alignment_records_its_failed_and_running_runs(
    monkeypatch, tmp_path, capsys
):
    """Under --include-deprecated on a deprecated de novo alignment, a prep_sample whose
    run there failed or is running stays reference-only and is recorded under
    `denovo.left_out` by biosample accession, state and reason."""
    deprecated_4 = {
        **_listed(4, _DENOVO_PARAMS),
        "status": "deprecated",
        "deprecation_reason": "contigs were misassembled",
    }
    _patched_two_pools(
        monkeypatch,
        resolve=_TWO_POOL_DENOVO_RESOLVE,
        listings={
            _POOL_A: {"alignments": [_listed(3, _PARAMS), deprecated_4]},
            _POOL_B: {"alignments": [_listed(13, _PARAMS_B), _listed(14, _DENOVO_PARAMS_B)]},
        },
    )
    completed = {(_POOL_A, 3): [1], (_POOL_B, 13): [2], (_POOL_A, 4): [1]}
    left = {
        (_POOL_A, 4): [
            {
                "prep_sample_idx": 2,
                "biosample_accession": "SAMEA2",
                "state": "incomplete",
                "reason": "failed",
            },
            {
                "prep_sample_idx": 9,
                "biosample_accession": "SAMEA9",
                "state": "incomplete",
                "reason": "in_progress",
            },
        ]
    }

    def _cohort(b, t, *, sequencing_run_idx, sequenced_pool_idx, alignment_idx, **flags):
        key = ((sequencing_run_idx, sequenced_pool_idx), alignment_idx)
        return {"prep_sample_idx": completed.get(key, []), "left_out": left.get(key, [])}

    monkeypatch.setattr(ftc, "_fetch_alignment_cohort", _cohort)
    args = _two_pool_args(
        tmp_path, prep_sample_idx=[1, 2], denovo_alignment_idx=4, include_deprecated=True
    )

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    denovo = _manifest(tmp_path)["table"]["denovo"]
    # Prep_sample 9 is not in the cohort, so it is not recorded.
    assert denovo["left_out"] == [
        {
            "export_id": None,
            "biosample_accession": "SAMEA2",
            "biosample_export_entity_id": None,
            "state": ftc.DENOVO_LEFT_OUT_FAILED,
            "reason": "failed",
        }
    ]
    assert "SAMEA2: failed (failed)" in capsys.readouterr().err
    assert "idx" not in json.dumps(denovo["left_out"])


def test_an_upstream_read_default_cohort_records_what_the_listing_left_out(
    monkeypatch, tmp_path, capsys
):
    """Under --include-deprecated-upstream the cohort route leaves out a prep_sample
    whose mask run is withdrawn; the build succeeds over the rest and records it in
    `table.left_out` by its biosample handles, with no `_idx`."""
    _patched(monkeypatch)
    monkeypatch.setattr(
        ftc,
        "_fetch_alignment_cohort",
        lambda *a, **k: {
            "prep_sample_idx": [1, 2],
            "left_out": [
                {
                    "prep_sample_idx": 5,
                    "biosample_accession": "SAMEA5",
                    "biosample_export_entity_id": "QB5",
                    "state": "not_processed",
                    "reason": "upstream_withdrawn",
                }
            ],
        },
    )
    args = _namespace(tmp_path, include_deprecated_upstream=True)

    assert ftc._handle_feature_table_build(args, parser=None) == 0
    table = _manifest(tmp_path)["table"]
    assert table["left_out"] == [
        {
            "export_id": None,
            "biosample_accession": "SAMEA5",
            "biosample_export_entity_id": "QB5",
            "state": "not_processed",
            "reason": "upstream_withdrawn",
        }
    ]
    assert "idx" not in json.dumps(table["left_out"])
    assert "SAMEA5: not_processed (upstream_withdrawn)" in capsys.readouterr().err


def test_an_exact_read_names_its_deprecated_upstream_as_read_under_include_deprecated(
    monkeypatch, capsys
):
    """A deprecated alignment read alone reports the deprecated mask under it in the
    same shape, and the stderr line names --include-deprecated, the flag it was read
    under."""

    def _call(method, base_url, token, path, json=None, **kwargs):
        return {"ticket": "dGlja2V0", "deprecated_upstreams": [_UPSTREAM]}

    monkeypatch.setattr(ftc._common, "call", _call)
    seen: dict[int, list] = {}
    ftc._create_alignment_doget_ticket(
        "http://cp",
        "tok",
        alignment_idx=3,
        prep_sample_idx=[1],
        columns=("prep_sample_idx",),
        include_deprecated=True,
        upstreams_read=seen,
        exact=True,
    )
    assert seen == {3: [_UPSTREAM]}
    err = capsys.readouterr().err
    assert "alignment 3 reads mask 6, which is deprecated" in err
    assert err.rstrip().endswith(f"read under {INCLUDE_DEPRECATED_FLAG}")
    assert INCLUDE_DEPRECATED_UPSTREAM_FLAG not in err


def test_a_short_later_part_is_reported_as_a_short_stream(monkeypatch, tmp_path, capsys):
    """Part 2's stream ends one row short of the data plane's count. Its check fails
    inside DuckDB's scan, which DuckDB reports as its own error; the build reports the
    short stream, not the analytic failing."""
    _patched_two_pools(monkeypatch, overcounted=b"alignment-13")
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "error: the stream" in err
    assert "stream 2 of 2" in err
    assert "the analytic failed" not in err


def test_a_later_part_of_another_schema_is_reported_as_such(monkeypatch, tmp_path, capsys):
    """Part 2's stream carries columns the first does not. The refusal is raised
    inside DuckDB's scan, which DuckDB reports as its own error; the build reports
    the schema, not the analytic failing."""
    _patched_two_pools(monkeypatch, reshaped=b"alignment-13")
    args = _two_pool_args(tmp_path, prep_sample_idx=[1, 2])

    assert ftc._handle_feature_table_build(args, parser=None) == 1
    err = capsys.readouterr().err
    assert "stream 2 of 2 has schema" in err
    assert "the analytic failed" not in err


def test_the_placement_fetch_posts_the_cohort_and_reads_the_ticket_answer(monkeypatch):
    """A POST to the assembly processing's placement ticket path carrying the reference,
    the cohort and the cap fraction; the JSON answer reads back as the response model."""
    from qiita_common.api_paths import PATH_ASSEMBLY_PLACEMENT_DOGET, PATH_ASSEMBLY_PREFIX

    answer = {
        "ticket": base64.b64encode(b"t").decode(),
        "placement_params_hash": "aa11",
        "placements_under_other_settings": 2,
    }
    calls = []

    def _call(method, base_url, token, path, *, json=None, **_):
        calls.append((method, path, json))
        return answer

    monkeypatch.setattr(ftc._common, "call", _call)
    got = ftc._fetch_assembly_placement(
        "http://cp",
        "tok",
        processing_idx=55,
        prep_sample_idx=[1, 2],
        reference_idx=7,
        cap_fraction=0.5,
    )
    assert got == AssemblyPlacementTicketResponse.model_validate(answer)
    assert calls == [
        (
            "POST",
            PATH_ASSEMBLY_PREFIX + PATH_ASSEMBLY_PLACEMENT_DOGET.format(processing_idx=55),
            {"reference_idx": 7, "prep_sample_idx": [1, 2], "cap_fraction": 0.5},
        )
    ]


def test_a_combined_tree_refuses_a_run_the_current_placement_has_not_placed(
    monkeypatch, tmp_path, capsys
):
    """The placement exists, but sample 2's run has none of it: qiita-901 counts as not
    placed with the current settings, and the build refuses as it does when the
    placement is missing. Control: qiita-900 is placed."""
    _patched_combined(monkeypatch, placements=[(1, 900, 0, 1.0, 0.05, 0.01, "aa11")], unplaced=[2])

    assert ftc._handle_feature_table_build(_combined_tree_args(tmp_path), parser=None) == 1
    assert "1 published de novo genome(s) come from assembly runs" in capsys.readouterr().err

    args = _combined_tree_args(tmp_path, tree_without_denovo_placement=True)
    assert ftc._handle_feature_table_build(args, parser=None) == 0
    assert "qiita-900" in _tree_tips(tmp_path / "table.tree.parquet")
    assert _manifest(tmp_path)["table"]["denovo"]["tree"]["genomes_with_no_current_placement"] == 1
