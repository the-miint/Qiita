import gzip
import os
import stat

import pytest
from qiita_common.log_tail import read_text_tail

from qiita_control_plane.routes.work_ticket import _RUN_APPLICABLE_STATES
from qiita_control_plane.scratch_reclaim import (
    RECLAIMABLE_STATES,
    compress_log,
    measure_workspace,
    reclaim_workspace,
)
from qiita_control_plane.workspace import (
    STEP_LOG_TAIL_MAX_BYTES,
    compressed_step_log,
    read_step_log_tail,
    step_log_tail,
)


def test_no_reclaimable_state_can_be_run_again():
    assert not set(RECLAIMABLE_STATES) & set(_RUN_APPLICABLE_STATES)


def _make_ticket(root, idx, *, attempts=2):
    ticket = root / str(idx)
    for attempt in range(1, attempts + 1):
        attempt_dir = ticket / "align" / f"attempt-{attempt}"
        for sub, name, data in [
            ("input", "params.json", b"{}"),
            ("output", "data.bin", b"x" * 100),
            ("output", "manifest.json", b"{}"),
            ("tmp", "scratch", b"t"),
            ("logs", "stdout", f"out-{attempt}".encode()),
            ("logs", "stderr", b""),
        ]:
            (attempt_dir / sub).mkdir(parents=True, exist_ok=True)
            (attempt_dir / sub / name).write_bytes(data)
        (attempt_dir / "runner.json").write_text("{}")
    return ticket


def _kept_log(attempt_dir, name):
    """A reclaimed log's bytes, read back from its gzip."""
    logs = attempt_dir / "logs"
    assert not (logs / name).exists()
    return gzip.decompress((logs / f"{name}.gz").read_bytes())


def test_reclaim_keeps_every_attempts_logs_and_removes_the_rest(tmp_path):
    ticket = _make_ticket(tmp_path, 7)

    assert reclaim_workspace(tmp_path, 7) == []

    for attempt in (1, 2):
        attempt_dir = ticket / "align" / f"attempt-{attempt}"
        assert sorted(p.name for p in attempt_dir.iterdir()) == ["logs"]
        assert _kept_log(attempt_dir, "stdout") == f"out-{attempt}".encode()
        assert _kept_log(attempt_dir, "stderr") == b""


def test_a_file_that_cannot_be_unlinked_does_not_stop_the_other_attempts(tmp_path, monkeypatch):
    ticket = _make_ticket(tmp_path, 7)
    real_unlink = os.unlink

    def unlink(path, *args, **kwargs):
        if os.path.basename(path) == "runner.json":
            raise PermissionError(13, "denied", path)
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", unlink)

    errors = reclaim_workspace(tmp_path, 7)

    assert len(errors) == 2 and all("runner.json" in e for e in errors)
    for attempt in (1, 2):
        attempt_dir = ticket / "align" / f"attempt-{attempt}"
        assert sorted(p.name for p in attempt_dir.iterdir()) == ["logs", "runner.json"]


def test_reclaim_unlinks_symlinks_without_following_them(tmp_path):
    root = tmp_path / "ticket"
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    ticket = _make_ticket(root, 7, attempts=1)
    output = ticket / "align" / "attempt-1" / "output"
    (output / "link-dir").symlink_to(outside, target_is_directory=True)
    (output / "link-file").symlink_to(outside / "keep.txt")
    (ticket / "align" / "attempt-1" / "top-link").symlink_to(outside, target_is_directory=True)

    assert reclaim_workspace(root, 7) == []

    assert (outside / "keep.txt").read_text() == "keep"
    assert not os.path.lexists(output / "link-dir")
    assert not os.path.lexists(ticket / "align" / "attempt-1" / "top-link")


def test_a_ticket_dir_that_is_a_symlink_is_refused_and_its_target_untouched(tmp_path):
    root = tmp_path / "ticket"
    root.mkdir()
    target = _make_ticket(tmp_path / "elsewhere", 7)
    (root / "7").symlink_to(target, target_is_directory=True)

    errors = reclaim_workspace(root, 7)

    assert len(errors) == 1 and "symlink" in errors[0]
    assert (target / "align" / "attempt-1" / "output" / "data.bin").exists()
    with pytest.raises(ValueError, match="symlink"):
        measure_workspace(root, 7)


def test_measure_counts_by_inode_and_only_frees_inodes_with_no_outside_link(tmp_path):
    root = tmp_path / "ticket"
    ticket = _make_ticket(root, 7, attempts=1)
    output = ticket / "align" / "attempt-1" / "output"
    (tmp_path / "staging").mkdir()
    os.link(output / "data.bin", tmp_path / "staging" / "data.bin")
    (output / "both.bin").write_bytes(b"y" * 50)
    os.link(output / "both.bin", output / "both-alias.bin")

    usage = measure_workspace(root, 7)

    # data.bin 100 is still linked outside; both.bin 50 counts once though linked twice
    assert usage.total_bytes == 162
    assert usage.reclaimable_bytes == 57
    assert usage.log_bytes == 5


def test_measure_reports_the_inodes_the_reclaim_leaves_behind(tmp_path):
    _make_ticket(tmp_path, 7, attempts=1)

    usage = measure_workspace(tmp_path, 7)

    # ticket/, align/, attempt-1/, logs/, and a gzip and a tail for each of stdout, stderr
    assert usage.kept_inodes == 8
    assert usage.uncompressed_log_bytes == usage.log_bytes == 5
    assert usage.inodes > usage.kept_inodes


@pytest.mark.parametrize("left", [["gz"], ["gz", "tail"], ["gz.partial"], ["gz", "tail.partial"]])
def test_measure_after_an_interrupted_run_counts_what_the_next_run_leaves(tmp_path, left):
    ticket = _make_ticket(tmp_path, 7, attempts=1)
    logs = ticket / "align" / "attempt-1" / "logs"
    for suffix in left:
        (logs / f"stdout.{suffix}").write_bytes(b"left by a stopped run")
    planned = measure_workspace(tmp_path, 7)

    assert reclaim_workspace(tmp_path, 7) == []

    after = measure_workspace(tmp_path, 7)
    assert planned.kept_inodes == after.inodes == after.kept_inodes == 8


def _lock_tree(root):
    for dirpath, dirnames, _ in os.walk(root, topdown=False):
        for d in dirnames:
            os.chmod(os.path.join(dirpath, d), 0o550)


def _unlock_tree(root):
    for dirpath, dirnames, _ in os.walk(root):
        os.chmod(dirpath, 0o700)
        for d in dirnames:
            os.chmod(os.path.join(dirpath, d), 0o700)


@pytest.fixture
def unlock_after(tmp_path):
    yield
    _unlock_tree(tmp_path)


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_read_only_container_output_dirs_are_reclaimed_and_logs_untouched(tmp_path, unlock_after):
    ticket = _make_ticket(tmp_path, 7, attempts=1)
    attempt_dir = ticket / "align" / "attempt-1"
    nested = attempt_dir / "output" / "ConvertJob" / "Reports"
    nested.mkdir(parents=True)
    (nested / "r.txt").write_text("x")
    _lock_tree(attempt_dir / "output")
    logs_mode = (attempt_dir / "logs").stat().st_mode

    assert reclaim_workspace(tmp_path, 7) == []

    assert sorted(p.name for p in attempt_dir.iterdir()) == ["logs"]
    assert _kept_log(attempt_dir, "stdout") == b"out-1"
    assert (attempt_dir / "logs").stat().st_mode == logs_mode


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_a_dir_that_cannot_be_made_writable_is_reported_and_the_rest_still_goes(
    unlock_after, tmp_path, monkeypatch
):
    ticket = _make_ticket(tmp_path, 7, attempts=1)
    attempt_dir = ticket / "align" / "attempt-1"
    locked = attempt_dir / "output" / "locked"
    locked.mkdir()
    (locked / "f").write_text("x")
    locked.chmod(0o500)
    real_chmod = os.chmod

    def chmod(path, mode, *args, **kwargs):
        if os.path.basename(path) == "locked":
            raise PermissionError(1, "not permitted", path)
        real_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(os, "chmod", chmod)

    errors = reclaim_workspace(tmp_path, 7)

    assert errors and any("locked" in e for e in errors)
    assert (locked / "f").exists()
    assert not (attempt_dir / "tmp").exists()
    assert _kept_log(attempt_dir, "stdout") == b"out-1"


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_a_read_only_dir_the_user_does_not_own_is_reported_not_chmodded(
    unlock_after, tmp_path, monkeypatch
):
    ticket = _make_ticket(tmp_path, 7, attempts=1)
    attempt_dir = ticket / "align" / "attempt-1"
    locked = attempt_dir / "output" / "locked"
    locked.mkdir()
    (locked / "f").write_text("x")
    locked.chmod(0o500)
    monkeypatch.setattr(os, "geteuid", lambda: os.stat(locked).st_uid + 1)
    chmods = []
    monkeypatch.setattr(os, "chmod", lambda *a, **k: chmods.append(a))

    errors = reclaim_workspace(tmp_path, 7)

    assert errors and any("locked" in e for e in errors)
    assert [a for a in chmods if (attempt_dir / "logs") not in a[0].parents] == []
    assert (locked / "f").exists()
    assert (attempt_dir / "logs" / "stdout.gz").exists()


# Around the route's byte cap, and over its line cap with short lines.
_TAIL_CASES = {
    "small": b"one\ntwo\nthree\n",
    "no trailing newline": b"one\ntwo",
    "at the byte cap": b"x" * (STEP_LOG_TAIL_MAX_BYTES - 2) + b"\nz",
    "one over the byte cap": b"x" * (STEP_LOG_TAIL_MAX_BYTES - 2) + b"\nyz",
    "two over the byte cap": b"x" * (STEP_LOG_TAIL_MAX_BYTES - 2) + b"\nyzw",
    "well over the byte cap": b"".join(b"line %d\n" % i for i in range(100_000)),
    "over the line cap": b"".join(b"%d\n" % i for i in range(6000)),
    "empty": b"",
}


def _log(tmp_path, data, mode=0o640):
    logs = tmp_path / "logs"
    logs.mkdir(exist_ok=True)
    log = logs / "stderr"
    log.write_bytes(data)
    log.chmod(mode)
    os.utime(log, (1_700_000_000, 1_700_000_000))
    return log


def test_reclaim_compresses_only_the_step_logs(tmp_path):
    ticket = _make_ticket(tmp_path, 7, attempts=1)
    other = ticket / "align" / "attempt-1" / "logs" / "other.log"
    other.write_bytes(b"not a step log")

    assert reclaim_workspace(tmp_path, 7) == []

    assert sorted(p.name for p in other.parent.iterdir()) == [
        "other.log",
        "stderr.gz",
        "stderr.tail",
        "stdout.gz",
        "stdout.tail",
    ]
    assert other.read_bytes() == b"not a step log"


@pytest.mark.parametrize("data", _TAIL_CASES.values(), ids=_TAIL_CASES.keys())
@pytest.mark.parametrize("max_lines", [1, 200, 5000])
def test_a_compressed_log_serves_the_same_tail_and_keeps_every_byte(tmp_path, data, max_lines):
    log = _log(tmp_path, data)
    before = read_step_log_tail(log, max_lines=max_lines)

    compress_log(log)

    assert not log.exists()
    assert gzip.decompress(compressed_step_log(log).read_bytes()) == data
    assert read_step_log_tail(log, max_lines=max_lines) == before


def test_the_compressed_files_keep_the_logs_permissions_and_times(tmp_path):
    log = _log(tmp_path, b"hello\n", mode=0o640)

    compress_log(log)

    for kept in (compressed_step_log(log), step_log_tail(log)):
        st = kept.stat()
        assert stat.S_IMODE(st.st_mode) == 0o640
        assert st.st_mtime == 1_700_000_000


def _route_view(log):
    return read_step_log_tail(log, max_lines=5000)


def test_a_run_interrupted_while_writing_the_gzip_is_finished_by_the_next(tmp_path):
    data = _TAIL_CASES["well over the byte cap"]
    log = _log(tmp_path, data)
    expected = _route_view(log)
    (log.parent / "stderr.gz.partial").write_bytes(b"half a gzip")
    assert _route_view(log) == expected

    compress_log(log)

    assert gzip.decompress(compressed_step_log(log).read_bytes()) == data
    assert sorted(p.name for p in log.parent.iterdir()) == ["stderr.gz", "stderr.tail"]
    assert _route_view(log) == expected


@pytest.mark.parametrize("left", [["gz"], ["gz", "tail"], ["tail"]])
def test_a_plain_log_rewrites_whatever_its_gzip_and_tail_hold(tmp_path, left):
    """An interrupted run, or a log written again after a reclaim, leaves files under
    the gzip's and tail's names that do not hold the plain log; the plain log wins."""
    log = _log(tmp_path, b"stale\n")
    compress_log(log)
    published = {"gz": compressed_step_log(log), "tail": step_log_tail(log)}
    for k in {"gz", "tail"} - set(left):
        published[k].unlink()
    data = _TAIL_CASES["well over the byte cap"]
    log.write_bytes(data)
    expected = read_text_tail(log, max_lines=5000, max_bytes=STEP_LOG_TAIL_MAX_BYTES)

    compress_log(log)

    assert not log.exists()
    assert gzip.decompress(compressed_step_log(log).read_bytes()) == data
    assert _route_view(log) == expected


def test_a_stdout_gz_that_is_not_a_gzip_is_replaced(tmp_path):
    logs = tmp_path / "logs"
    logs.mkdir()
    log = logs / "stdout"
    log.write_bytes(b"the real stdout\n")
    compressed_step_log(log).write_bytes(b"not a gzip")

    compress_log(log)

    assert gzip.decompress(compressed_step_log(log).read_bytes()) == b"the real stdout\n"
    assert _route_view(log) == ("the real stdout", False)


def test_reclaiming_a_reclaimed_ticket_changes_nothing(tmp_path):
    ticket = _make_ticket(tmp_path, 7, attempts=1)
    assert reclaim_workspace(tmp_path, 7) == []
    logs = ticket / "align" / "attempt-1" / "logs"
    snapshot = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in logs.iterdir()}

    assert reclaim_workspace(tmp_path, 7) == []

    assert {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in logs.iterdir()} == snapshot
    assert measure_workspace(tmp_path, 7).uncompressed_log_bytes == 0


def test_a_symlink_named_as_a_step_log_is_left_alone(tmp_path):
    root = tmp_path / "ticket"
    ticket = _make_ticket(root, 7, attempts=1)
    outside = tmp_path / "outside.txt"
    outside.write_text("keep")
    logs = ticket / "align" / "attempt-1" / "logs"
    (logs / "stdout").unlink()
    (logs / "stdout").symlink_to(outside)

    assert reclaim_workspace(root, 7) == []

    assert (logs / "stdout").is_symlink()
    assert outside.read_text() == "keep"
    assert not compressed_step_log(logs / "stdout").exists()
    assert not step_log_tail(logs / "stdout").exists()


def test_the_compressed_files_take_the_logs_group(tmp_path):
    log = _log(tmp_path, b"hello\n")
    other = [g for g in os.getgroups() if g != log.stat().st_gid]
    if other:
        os.chown(log, -1, other[0])
    gid = log.stat().st_gid

    compress_log(log)

    assert compressed_step_log(log).stat().st_gid == gid
    assert step_log_tail(log).stat().st_gid == gid


def test_a_log_reclaim_removes_while_the_route_reads_it_is_read_from_its_tail(
    tmp_path, monkeypatch
):
    import qiita_control_plane.workspace as workspace

    log = _log(tmp_path, _TAIL_CASES["well over the byte cap"])
    expected = _route_view(log)
    real = workspace.read_text_tail

    def reclaim_first(path, **kwargs):
        if path == log:
            compress_log(log)
        return real(path, **kwargs)

    monkeypatch.setattr(workspace, "read_text_tail", reclaim_first)

    assert _route_view(log) == expected
