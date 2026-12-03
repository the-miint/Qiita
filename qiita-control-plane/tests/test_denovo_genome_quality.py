"""`fetch_denovo_genome_quality` runs its DuckDB join on a worker thread."""

import threading

from qiita_control_plane import denovo_genome_quality
from qiita_control_plane.testing.flight import fake_bin_quality


async def test_the_join_runs_off_the_event_loop(monkeypatch):
    fake_bin_quality(monkeypatch)
    loop_thread = threading.get_ident()
    seen: list[int] = []
    real_join = denovo_genome_quality.join_denovo_genome_quality

    async def no_subjects(pool, *, prep_sample_idx, processing_idx):
        return []

    def recording_join(subjects, quality):
        seen.append(threading.get_ident())
        return real_join(subjects, quality)

    monkeypatch.setattr(denovo_genome_quality, "fetch_assembly_genome_subject", no_subjects)
    monkeypatch.setattr(denovo_genome_quality, "join_denovo_genome_quality", recording_join)
    table, unscored = await denovo_genome_quality.fetch_denovo_genome_quality(
        None,
        prep_sample_idx=[1],
        processing_idx=2,
        data_plane_url="grpc://stub:0",
        signing_key=b"\x00" * 32,
    )

    assert table.num_rows == 0 and unscored == {}
    assert seen and loop_thread not in seen
