"""The pages' one Markdown configuration (`pages.markdown`): raw HTML shown as text,
and a `javascript:` link left as text."""

from qiita_control_plane.pages.markdown import render_markdown


def test_raw_html_comes_out_escaped():
    html = render_markdown("<script>alert(1)</script>\n\nA <b>bold</b> <img src=x onerror=y>.")
    assert "<script>" not in html and "<b>" not in html and "<img" not in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "&lt;b&gt;bold&lt;/b&gt;" in html


def test_a_javascript_link_stays_text():
    html = render_markdown("[click](javascript:alert(1))")
    assert "<a " not in html
    assert "javascript:alert(1)" in html


def test_markdown_renders():
    html = render_markdown("# Title\n\n- **one**\n- [two](https://example.org)\n")
    assert "<h1>Title</h1>" in html
    assert "<strong>one</strong>" in html
    assert '<a href="https://example.org">two</a>' in html


def test_a_heading_offset_moves_headings_down_and_stops_at_h6():
    html = render_markdown("# One\n\n## Two\n\n##### Five", heading_offset=2)
    assert "<h3>One</h3>" in html and "<h4>Two</h4>" in html and "<h6>Five</h6>" in html
    assert "<h1>" not in html
