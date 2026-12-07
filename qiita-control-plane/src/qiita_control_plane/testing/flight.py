"""Test support for the control plane's data-plane Flight calls: how a busy refusal
reaches pyarrow, and a Flight client stand-in that raises it."""

# How a busy data plane reaches this layer. The data plane refuses a request it has
# no free DuckLake connection for with gRPC RESOURCE_EXHAUSTED; this string is what
# a pyarrow client raised for that status in a probe (pyarrow 23.0.1, grpcio 1.80.0,
# a generic gRPC server answering RESOURCE_EXHAUSTED, with gRPC UNAVAILABLE as the
# control). pyarrow surfaces this status as `ArrowInvalid`, a ValueError rather than
# a FlightError.
REAL_BUSY_REFUSAL = (
    "gRPC returned resource exhausted error, with message: data plane busy: all 8 "
    "DuckLake connections are in use; retry. gRPC client debug context: "
    "UNKNOWN:Error received from peer ipv4:127.0.0.1:50051 {grpc_status:8, "
    'grpc_message:"data plane busy: all 8 DuckLake connections are in use; retry"}. '
    "Client context: IOError: Server never sent a data message."
)


def flight_client_raising(exc: BaseException) -> type:
    """A `pyarrow.flight.FlightClient` stand-in whose `do_action` raises `exc`, for
    patching below the action library so its own error handling runs."""

    class _Client:
        def __init__(self, url):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def do_action(self, action, options=None):
            raise exc

    return _Client


def fake_bin_quality(monkeypatch, *, data_plane_url: str | None = None) -> dict:
    """Replace `denovo_genome_quality`'s `bin_quality` DoGet with rows from the
    returned state, and record each signed ticket's table and filter.

    The join reads three stream columns (`genome_idx`, `completeness`,
    `contamination`); the rows also carry `prep_sample_idx`, `kind`, `bin_id`,
    `marker_lineage` and `strain_heterogeneity`, so the stand-in is not narrower than
    the real stream: the join projects to the score columns, and a stand-in carrying
    only those would pass whether or not it did.

    Set `state["rows"]` to `(prep_sample_idx, genome_idx, completeness,
    contamination)` tuples (`genome_idx` None for a row loaded before the column
    existed), or `state["error"]` to an exception the DoGet raises.
    `state["filters"]` collects `(table, filter)` per `sign_ticket` call. With
    `data_plane_url`, a DoGet at any other URL fails the test.
    """
    import pyarrow as pa

    from .. import denovo_genome_quality

    state: dict = {"rows": [], "filters": [], "error": None}

    def _fake_do_get(url, ticket_bytes):
        if data_plane_url is not None:
            assert url == data_plane_url
        if state["error"] is not None:
            raise state["error"]
        rows = state["rows"]
        return pa.table(
            {
                "prep_sample_idx": pa.array([r[0] for r in rows], pa.int64()),
                "kind": pa.array(["MAG"] * len(rows), pa.string()),
                "bin_id": pa.array(["bin.1"] * len(rows), pa.string()),
                "completeness": pa.array([r[2] for r in rows], pa.float64()),
                "contamination": pa.array([r[3] for r in rows], pa.float64()),
                "marker_lineage": pa.array([None] * len(rows), pa.string()),
                "strain_heterogeneity": pa.array([None] * len(rows), pa.float64()),
                "genome_idx": pa.array([r[1] for r in rows], pa.int64()),
            }
        )

    real_sign = denovo_genome_quality.sign_ticket

    def _recording_sign(**kwargs):
        state["filters"].append((kwargs["table"], kwargs["filter"]))
        return real_sign(**kwargs)

    monkeypatch.setattr(denovo_genome_quality, "do_get_bin_quality", _fake_do_get)
    monkeypatch.setattr(denovo_genome_quality, "sign_ticket", _recording_sign)
    return state


def fake_placement(monkeypatch) -> dict:
    """Replace `denovo_placement`'s data-plane read, and its reads of the active krepp
    build and the linked krepp version, with the returned state.

    `state["build"]` is the active krepp build's `reference_index_idx` (None: the
    reference has none); `state["krepp"]` the linked krepp version. `state["rows"]` is
    `(prep_sample_idx, processing_idx, genome_idx, edge_num, like_weight_ratio,
    distal_length, pendant_length)` candidates of current runs, `state["runs"]`
    `(prep_sample_idx, processing_idx)` current runs with no candidate, and
    `state["stale"]` runs that are not current. The candidate DoGet streams, in
    `PLACEMENT_GENOME_CANDIDATE_COLUMNS` order, the candidates and stale runs whose run
    key the ticket's filter names, and an `unplaced` row for each prep_sample of the
    filter with no run of the asked placements, as the data plane's macro answers.
    `state["error"]` is an exception the DoGet raises. `state["filters"]` collects
    `(table, filter)` per `sign_ticket` call.
    """
    import pyarrow as pa
    from qiita_common.placement_constants import (
        PLACEMENT_GENOME_CANDIDATE_COLUMNS,
        PLACEMENT_RUN_STATUS_CURRENT,
        PLACEMENT_RUN_STATUS_STALE,
        PLACEMENT_RUN_STATUS_UNPLACED,
    )

    from .. import denovo_placement

    state: dict = {
        "build": None,
        "krepp": "test-krepp",
        "stale": [],
        "runs": [],
        "rows": [],
        "error": None,
        "filters": [],
    }

    async def _fake_build(pool, reference_idx):
        if state["build"] is None:
            return None
        return {"reference_index_idx": state["build"], "reference_idx": reference_idx}

    def _fake_do_get(url, ticket_bytes):
        if state["error"] is not None:
            raise state["error"]
        _, asked = state["filters"][-1]
        rows = [(*r, PLACEMENT_RUN_STATUS_CURRENT) for r in state["rows"]]
        rows += [(ps, p, *[None] * 5, PLACEMENT_RUN_STATUS_STALE) for ps, p in state["stale"]]
        rows = [
            r for r in rows if r[0] in asked["prep_sample_idx"] and r[1] in asked["processing_idx"]
        ]
        with_run = {r[0] for r in rows} | {
            ps
            for ps, p in state["runs"]
            if ps in asked["prep_sample_idx"] and p in asked["processing_idx"]
        }
        rows += [
            (ps, *[None] * 6, PLACEMENT_RUN_STATUS_UNPLACED)
            for ps in asked["prep_sample_idx"]
            if ps not in with_run
        ]
        types = [pa.int64()] * 4 + [pa.float64()] * 3 + [pa.string()]
        return pa.table(
            {
                name: pa.array([r[i] for r in rows], types[i])
                for i, name in enumerate(PLACEMENT_GENOME_CANDIDATE_COLUMNS)
            }
        )

    real_sign = denovo_placement.sign_ticket

    def _recording_sign(**kwargs):
        state["filters"].append((kwargs["table"], kwargs["filter"]))
        return real_sign(**kwargs)

    monkeypatch.setattr(denovo_placement, "active_krepp_build", _fake_build)
    monkeypatch.setattr(denovo_placement, "linked_krepp_version", lambda: state["krepp"])
    monkeypatch.setattr(denovo_placement, "do_get_placement", _fake_do_get)
    monkeypatch.setattr(denovo_placement, "sign_ticket", _recording_sign)
    return state
