"""Unit tests for the email renderer (no DB, no network)."""

import os
from datetime import UTC, datetime

import pytest
from jinja2 import TemplateSyntaxError

from qiita_control_plane.notify.render import (
    _BUNDLE_PARTS,
    _TEMPLATES_DIR,
    EMAIL_BUNDLES,
    EMAIL_ENVIRONMENT,
    EMAIL_TEMPLATE_EXTENSION,
    MAX_DETAIL_ROWS,
    build_email_environment,
    load_email_templates,
    render_work_ticket_digest,
    template_sha,
)
from qiita_control_plane.template_loading import load_templates


def _load(environment):
    return load_templates(environment, extensions=[EMAIL_TEMPLATE_EXTENSION])


_GENERATED_AT = datetime(2026, 7, 1, 12, 30, 45, tzinfo=UTC)


def _ticket(idx: int, *, state: str = "completed", failure_reason=None, action_id="align"):
    return {
        "idx": idx,
        "action_id": action_id,
        "action_version": "v1",
        "state": state,
        "failure_reason": failure_reason,
    }


def test_renders_subject_text_html():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1), _ticket(2, state="failed", failure_reason="boom")],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    assert rendered.subject == "[qiita-miint] 2 work tickets finished"
    # Both counts appear in the text body.
    assert "1 completed" in rendered.text
    assert "1 failed" in rendered.text
    assert "ticket 1" in rendered.text
    assert "ticket 2" in rendered.text
    assert "boom" in rendered.text
    assert rendered.html  # HTML alternative is present.


def test_subject_singular_for_one_ticket():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    assert rendered.subject == "[qiita-miint] 1 work ticket finished"


def test_html_escapes_failure_reason_and_action_id():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[
            _ticket(
                1,
                state="failed",
                failure_reason="<script>alert('x')</script>",
                action_id="do <bad>",
            )
        ],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    # Autoescape neutralizes the markup in the HTML body...
    assert "<script>" not in rendered.html
    assert "&lt;script&gt;" in rendered.html
    assert "&lt;bad&gt;" in rendered.html
    # ...while the plain-text body carries the raw characters (no escaping).
    assert "<script>alert('x')</script>" in rendered.text
    assert "do <bad>" in rendered.text


def test_subject_is_single_line():
    # A template that emitted a newline would be a header-injection vector;
    # the renderer collapses whitespace to a single line.
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    assert "\n" not in rendered.subject
    assert "\r" not in rendered.subject


def test_detail_list_truncated_with_overflow():
    tickets = [_ticket(i) for i in range(MAX_DETAIL_ROWS + 25)]
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=tickets,
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    # The subject counts the full set...
    assert f"{MAX_DETAIL_ROWS + 25}" in rendered.subject
    # ...but the detail list is capped and the overflow is summarized.
    assert "... and 25 more" in rendered.text
    assert f"ticket {MAX_DETAIL_ROWS - 1}" in rendered.text
    # Row beyond the cap is not spelled out individually.
    assert f"ticket {MAX_DETAIL_ROWS + 24}:" not in rendered.text


def test_utc_label_present():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    assert "2026-07-01 12:30:45 UTC" in rendered.text
    assert "2026-07-01 12:30:45 UTC" in rendered.html


def test_contact_email_rendered_when_supplied():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
        contact_email="qiita-help@example.org",
    )
    assert "qiita-help@example.org" in rendered.text
    assert "qiita-help@example.org" in rendered.html
    # The HTML variant links the address for one-click contact.
    assert 'href="mailto:qiita-help@example.org"' in rendered.html
    # The old "please do not reply" line is gone — we set a Reply-To.
    assert "do not reply" not in rendered.text
    assert "do not reply" not in rendered.html


def test_contact_email_omitted_degrades_cleanly():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    # No address, no contact sentence, but the automated-message note remains.
    assert "automated message from qiita-miint" in rendered.text
    assert "Questions?" not in rendered.text
    assert "mailto:" not in rendered.html


def _active(state: str, n: int, *, action_id="align", version="v1"):
    return {"action_id": action_id, "action_version": version, "state": state, "n": n}


def test_detail_rows_are_one_per_line():
    # Regression: with trim_blocks on, the `{% endif %}` closing the optional
    # failure-reason clause sits at end-of-line and swallows the row's newline,
    # so every detail row (and the footer behind them) collapsed onto one line.
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1, state="failed", failure_reason="boom"), _ticket(2)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    lines = rendered.text.splitlines()
    assert "  - ticket 1: align v1 -> failed (boom)" in lines
    assert "  - ticket 2: align v1 -> completed" in lines
    # The footer is its own line, not glued to the last detail row.
    assert "Generated at 2026-07-01 12:30:45 UTC." in lines


def test_partial_download_row_flags_failed_runs_and_batch_in_text_and_html():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[
            {**_ticket(1, action_id="download-ena-study"), "failed_runs": 3, "batch_idx": 7},
            {**_ticket(2, action_id="download-ena-study"), "failed_runs": 1, "batch_idx": None},
            _ticket(3, action_id="download-ena-study"),
        ],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    lines = rendered.text.splitlines()
    assert (
        "  - ticket 1: download-ena-study v1 -> completed,"
        " partial: 3 runs failed (see qiita ena-import-status 7)"
    ) in lines
    assert "  - ticket 2: download-ena-study v1 -> completed, partial: 1 run failed" in lines
    assert "  - ticket 3: download-ena-study v1 -> completed" in lines
    assert "partial: 3 runs failed" in rendered.html
    assert "qiita ena-import-status 7" in rendered.html
    assert rendered.html.count("partial:") == 2


def test_download_row_names_where_its_reads_came_from_in_text_and_html():
    """A landed download says how many of its pool's stored runs came from each
    archive: runs, not reads, so the label says runs."""
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[
            {
                **_ticket(1, action_id="download-ena-study"),
                "reads_sources": {"sra": 3, "ena": 1},
            },
            {
                **_ticket(2, action_id="download-ena-study"),
                "failed_runs": 1,
                "batch_idx": 7,
                "reads_sources": {"ena": 2},
            },
        ],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    lines = rendered.text.splitlines()
    assert (
        "  - ticket 1: download-ena-study v1 -> completed, stored runs: 3 from SRA, 1 from ENA"
        in lines
    )
    assert (
        "  - ticket 2: download-ena-study v1 -> completed,"
        " partial: 1 run failed (see qiita ena-import-status 7), stored runs: 2 from ENA"
    ) in lines
    assert "stored runs: 3 from SRA, 1 from ENA" in " ".join(rendered.html.split())
    assert "stored runs: 2 from ENA" in " ".join(rendered.html.split())


def test_active_count_reported_in_body_and_subject():
    # A digest sent mid-fanout must say where in the batch the recipient is, not
    # just what terminalized.
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1, state="failed", failure_reason="boom")],
        generated_at=_GENERATED_AT,
        held_total=0,
        active_rows=[_active("queued", 3), _active("processing", 20)],
    )
    assert rendered.subject == "[qiita-miint] 1 work ticket finished, 23 still active"
    assert "23 still active (3 queued, 20 processing)." in rendered.text
    assert "23 still active" in rendered.html
    assert "3 queued, 20 processing" in rendered.html


def test_no_active_tickets_says_so_explicitly():
    # The "batch is done, act now" signal. Silence would be indistinguishable
    # from "we didn't look".
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    assert "No other work tickets of yours are still active." in rendered.text
    assert "No other work tickets of yours are still active." in rendered.html
    # Nothing in flight → the subject stays as it was.
    assert rendered.subject == "[qiita-miint] 1 work ticket finished"
    assert "still active (" not in rendered.text


def test_held_for_redrive_bucket_is_reported():
    # Retriable-FAILED is withheld from the owed set AND is terminal, so it is in
    # neither of the other two buckets. Without its own line, a digest would tell
    # a recipient nothing is active while N of their tickets sit dead on infra.
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=3,
    )
    assert "No other work tickets of yours are still active." in rendered.text
    assert "3 held after an infrastructure failure" in rendered.text
    assert "qiita ticket run" in rendered.text
    assert "3 held after an infrastructure failure" in rendered.html
    # The redrive hint is a literal in the HTML, so its angle brackets escape.
    assert "<idx>" not in rendered.html
    assert "&lt;idx&gt;" in rendered.html


def test_no_held_tickets_renders_no_redrive_line():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    assert "held after an infrastructure" not in rendered.text
    assert "held after an infrastructure" not in rendered.html


def test_active_states_listed_in_lifecycle_order():
    # pending → queued → processing, not alphabetical (which would lead with
    # "processing").
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        held_total=0,
        active_rows=[_active("processing", 1), _active("pending", 2), _active("queued", 3)],
    )
    assert "6 still active (2 pending, 3 queued, 1 processing)." in rendered.text


def test_terminal_counts_listed_in_lifecycle_order():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1, state="failed"), _ticket(2, state="no_data"), _ticket(3)],
        generated_at=_GENERATED_AT,
        active_rows=[],
        held_total=0,
    )
    counts = [ln.strip() for ln in rendered.text.splitlines() if ln.startswith("  1 ")]
    assert counts == ["1 completed", "1 no_data", "1 failed"]


def test_per_action_breakdown_only_when_active_spans_several_actions():
    single = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        held_total=0,
        active_rows=[_active("processing", 20, action_id="bam-to-parquet")],
    )
    # One fanned-out action: the per-action line would just restate the summary.
    assert "20 still active (20 processing)." in single.text
    assert "bam-to-parquet" not in single.text

    several = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[
            _active("processing", 20, action_id="bam-to-parquet"),
            _active("pending", 4, action_id="read-mask", version="v2"),
            _active("queued", 1, action_id="read-mask", version="v2"),
        ],
        held_total=0,
    )
    assert "25 still active (4 pending, 1 queued, 20 processing)." in several.text
    assert "  20 bam-to-parquet v1 (20 processing)" in several.text
    assert "  5 read-mask v2 (4 pending, 1 queued)" in several.text


def test_html_escapes_active_action_id():
    rendered = render_work_ticket_digest(
        recipient="pi@example.org",
        tickets=[_ticket(1)],
        generated_at=_GENERATED_AT,
        active_rows=[
            _active("queued", 1, action_id="do <bad>"),
            _active("queued", 1, action_id="fine"),
        ],
        held_total=0,
    )
    assert "do <bad>" not in rendered.html
    assert "do &lt;bad&gt;" in rendered.html


def test_template_sha_is_stable_hex():
    a = template_sha("work_ticket_digest")
    b = template_sha("work_ticket_digest")
    assert a == b
    assert len(a) == 64
    int(a, 16)  # hex


def test_state_order_table_is_immutable():
    # A module-level lookup table shared by every render: a stray write from one
    # caller would corrupt every subsequent email. MappingProxyType makes that a
    # TypeError at the write rather than a mystery downstream.
    import pytest

    from qiita_control_plane.notify.render import _STATE_ORDER

    with pytest.raises(TypeError):
        _STATE_ORDER["cancelled"] = 99


def test_a_loaded_template_is_not_read_from_disk_again(tmp_path):
    """A deploy writes new templates under the running process before its restart;
    the process keeps the ones it loaded at startup."""
    template = tmp_path / "digest.txt.j2"
    template.write_text("old")
    environment = build_email_environment(tmp_path)
    _load(environment)
    template.write_text("new")
    later = template.stat().st_mtime + 10
    os.utime(template, (later, later))
    assert environment.get_template("digest.txt.j2").render() == "old"
    assert EMAIL_ENVIRONMENT.auto_reload is False


def test_the_startup_load_takes_each_bundles_template_sha():
    """The receipt's hash is of the files read at startup, like the templates."""
    template_sha.cache_clear()
    load_email_templates()
    assert template_sha.cache_info().currsize == len(EMAIL_BUNDLES)


def test_a_template_that_does_not_parse_fails_the_load(tmp_path):
    (tmp_path / "broken.txt.j2").write_text("{% if %}")
    with pytest.raises(TemplateSyntaxError):
        _load(build_email_environment(tmp_path))


def test_an_empty_template_directory_fails_the_load(tmp_path):
    with pytest.raises(RuntimeError, match="no templates ending in"):
        _load(build_email_environment(tmp_path))


def test_a_file_that_is_not_a_template_does_not_stop_the_load(tmp_path):
    """A `.DS_Store`, an editor's swap or lock file, or a macOS resource fork
    (`._<name>`, which keeps the extension) beside the templates is not read."""
    (tmp_path / "digest.txt.j2").write_text("fine")
    (tmp_path / ".DS_Store").write_bytes(b"\x00\x05\x16\x07\x00\x02\xff")
    (tmp_path / ".digest.txt.j2.swp").write_bytes(b"\xff\xfe")
    (tmp_path / "._digest.txt.j2").write_bytes(b"\x00\x05\x16\x07\xff\xfe")
    (tmp_path / ".#digest.txt.j2").write_bytes(b"\xff\xfe")
    assert _load(build_email_environment(tmp_path)) == ["digest.txt.j2"]


def test_email_bundles_match_the_template_files():
    """Every bundle `render_email` renders has its files, and every file belongs to
    a bundle it renders."""
    names = sorted(p.name for p in _TEMPLATES_DIR.glob(f"*.{EMAIL_TEMPLATE_EXTENSION}"))
    assert sorted({name.split(".", 1)[0] for name in names}) == sorted(EMAIL_BUNDLES)
    assert names == sorted(
        f"{bundle}.{part}.{EMAIL_TEMPLATE_EXTENSION}"
        for bundle in EMAIL_BUNDLES
        for part in _BUNDLE_PARTS
    )
