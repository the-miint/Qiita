"""References, "What can I run", the missing-translations page, About and the
terms' Markdown, against stubbed in-process API answers."""

import logging
import re

import pytest
from qiita_common.api_paths import (
    URL_ACTION_LIST,
    URL_ADMIN_TRANSLATION,
    URL_AUTH_LOGIN,
    URL_REFERENCE_PREFIX,
    URL_TERMS,
)
from qiita_common.models import ReferenceStatus, UiLanguage
from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_ADMIN_TRANSLATION,
    PAGE_REFERENCE,
    PAGE_TERMS,
    PAGE_WORKFLOW,
)

from qiita_control_plane.auth.token import BROWSER_SESSION_IDLE_LIMIT, BROWSER_SESSION_LIFETIME
from qiita_control_plane.pages import about as about_module
from qiita_control_plane.pages import bibliography as bibliography_module
from qiita_control_plane.pages.api_client import ApiAnswer
from qiita_control_plane.pages.bibliography import (
    BIBLIOGRAPHY_PATH,
    Bibliography,
    BibliographyUnavailable,
    load_app_bibliography,
    load_bibliography,
)
from qiita_control_plane.pages.i18n import page_language
from qiita_control_plane.pages.reference import reference_status_badge
from qiita_control_plane.terms import Terms, load_terms, packaged_terms_file
from qiita_control_plane.testing.html_checks import assert_no_inline_style_or_script

from .conftest import CONTACT_EMAIL, SESSION_TOKEN, client_for, page_settings, stub_session


def _ok(body: object) -> ApiAnswer:
    return ApiAnswer(status_code=200, body=body)


def _main(html: str) -> str:
    return html.split('<main id="main"', 1)[1].split("</main>", 1)[0]


def _cli_profile() -> dict[str, object]:
    return {
        "ui_language": "",
        "ui_color_scheme": "",
        "ui_density": "",
        "ui_show_cli_commands": True,
    }


def _reference(idx: int, name: str, status: str = "active") -> dict:
    return {
        "reference_idx": idx,
        "name": name,
        "version": "1.0",
        "kind": "sequence_reference",
        "status": status,
        "is_host": idx == 1,
        "created_by_idx": 4321,
        "created_at": "2026-10-01T00:00:00+00:00",
    }


# ---------- references ----------


def test_every_reference_status_has_a_badge():
    with page_language(UiLanguage.EN_US):
        labels = {reference_status_badge(status).label for status in ReferenceStatus}
    assert len(labels) == len(ReferenceStatus)


@pytest.mark.parametrize("signed_in", [False, True])
async def test_the_reference_page_names_references_by_name_and_version(
    main_app, as_viewer, api_stub, signed_in
):
    if signed_in:
        as_viewer(stub_session(profile=_cli_profile()))
    api_stub.answers[("GET", URL_REFERENCE_PREFIX)] = _ok(
        [_reference(9_876_501, "hg38"), _reference(9_876_502, "gtdb", "indexing")]
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_REFERENCE)

    assert response.status_code == 200, response.text
    (call,) = api_stub.calls_to("GET", URL_REFERENCE_PREFIX)
    assert call["token"] == (SESSION_TOKEN if signed_in else None)
    assert call["params"] is None
    main = _main(response.text)
    assert "hg38" in main and "gtdb" in main and "Indexing" in main
    for idx in ("9876501", "9876502", "4321"):
        assert idx not in response.text
    assert "data-requires-js" not in response.text
    assert ("qiita reference list" in main) is signed_in
    assert_no_inline_style_or_script(response.text)


@pytest.mark.parametrize("body", [None, {"unexpected": 1}, [{"unexpected": 1}]])
@pytest.mark.parametrize(
    ("page", "url"),
    [
        (PAGE_REFERENCE, URL_REFERENCE_PREFIX),
        (PAGE_WORKFLOW, URL_ACTION_LIST),
        (PAGE_ADMIN_TRANSLATION, URL_ADMIN_TRANSLATION),
    ],
)
async def test_a_read_whose_body_the_page_cannot_use_is_the_502_page(
    main_app, as_viewer, api_stub, page, url, body
):
    as_viewer(stub_session())
    api_stub.answers[("GET", url)] = ApiAnswer(200, body)
    async with client_for(main_app) as client:
        response = await client.get(page)
    assert response.status_code == 502
    assert "<h1>Something went wrong</h1>" in response.text
    assert "status 200" not in response.text


async def test_a_failed_reference_read_shows_the_reason(main_app, api_stub):
    api_stub.answers[("GET", URL_REFERENCE_PREFIX)] = ApiAnswer(503, {"detail": "db down"})
    async with client_for(main_app) as client:
        response = await client.get(PAGE_REFERENCE)
    assert response.status_code == 503
    assert "The references could not be read." in response.text and "db down" in response.text


# ---------- what can I run ----------


async def test_the_workflow_page_lists_the_callers_actions(main_app, as_viewer, api_stub):
    as_viewer(stub_session(profile=_cli_profile()))
    api_stub.answers[("GET", URL_ACTION_LIST)] = _ok(
        {
            "actions": [
                {
                    "action_id": "sylph-profile",
                    "action_version": "1.1.0",
                    "target_kind": "prep_sample",
                    "description": "Profile <reads>",
                    "human_roles": ["user"],
                    "service": False,
                }
            ]
        }
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_WORKFLOW)
    assert response.status_code == 200, response.text
    main = _main(response.text)
    assert "<h1>What can I run</h1>" in main
    assert "sylph-profile" in main and "1.1.0" in main and "prep_sample" in main
    assert '<span lang="en">Profile &lt;reads&gt;</span>' in main
    assert "qiita action list" in main
    assert api_stub.calls_to("GET", URL_ACTION_LIST)[0]["token"] == SESSION_TOKEN


async def test_the_workflow_page_sends_a_visitor_to_sign_in(main_app, api_stub):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_WORKFLOW)
    assert response.status_code == 303
    assert response.headers["location"].startswith(URL_AUTH_LOGIN)
    assert not api_stub.calls


# ---------- missing translations ----------


async def test_the_translation_page_renders_the_report(main_app, as_viewer, api_stub):
    as_viewer(stub_session(profile=_cli_profile()))
    message = {"msgid": "Hello <x>", "msgid_plural": None, "context": None}
    api_stub.answers[("GET", URL_ADMIN_TRANSLATION)] = _ok(
        {
            "reference_language": "en-US",
            "languages": [
                {
                    "language": "es-MX",
                    "missing": [message],
                    "placeholder_mismatches": [
                        {
                            "message": {
                                "msgid": "%(n)s items",
                                "msgid_plural": None,
                                "context": None,
                            },
                            "reference_placeholders": ["%(n)s"],
                            "placeholders": ["%(m)s"],
                            "format_error": None,
                        }
                    ],
                }
            ],
        }
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_ADMIN_TRANSLATION)
    assert response.status_code == 200, response.text
    main = _main(response.text)
    assert "Hello &lt;x&gt;" in main and "%(m)s" in main
    assert "qiita-admin translation list" in main


async def test_the_translation_page_shows_the_apis_refusal(main_app, as_viewer, api_stub):
    as_viewer(stub_session())
    api_stub.answers[("GET", URL_ADMIN_TRANSLATION)] = ApiAnswer(
        403, {"detail": "requires system_role >= wet_lab_admin"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_ADMIN_TRANSLATION)
    assert response.status_code == 403
    assert "<h1>You cannot see this page</h1>" in response.text
    assert "requires system_role &gt;= wet_lab_admin" in response.text


# ---------- About ----------


async def test_about_renders_the_bibliography_and_the_statement(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_ABOUT)
    assert response.status_code == 200, response.text
    main = _main(response.text)
    design = main.split('id="h-design"')[1]
    assert 'data-bibliography="rendered"' in design
    assert "3b390e01199dd40ec1a3b51f938ce3b0cd2e579e" in design
    for url in (
        "https://www.w3.org/TR/WCAG22/",
        "https://www.w3.org/WAI/ARIA/apg/",
        "https://designsystem.digital.gov/",
        "https://design-system.service.gov.uk/",
        "https://www.gov.uk/service-manual",
        "https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html",
        "https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html",
        "https://csrc.nist.gov/pubs/sp/800/63/b/4/final",
    ):
        assert f'<a href="{url}">' in design, url
    statement = main.split('id="h-accessibility"')[1].split('id="h-design"')[0]
    hours = int(BROWSER_SESSION_LIFETIME.total_seconds() // 3600)
    minutes = int(BROWSER_SESSION_IDLE_LIMIT.total_seconds() // 60)
    seconds = page_settings().auth_handoff_freshness_seconds
    assert f"at most {hours} hours" in statement
    assert f"After {minutes} minutes without activity" in statement
    assert f"within {seconds} seconds" in statement
    assert f"mailto:{CONTACT_EMAIL}" in statement
    assert "level AA" in statement and "https://www.w3.org/TR/WCAG22/" in statement
    assert f'datetime="{about_module.ACCESSIBILITY_CLAIM_DATE.isoformat()}"' in statement
    assert "Settings, for a visitor who is not signed in" in statement
    assert 'class="cli"' not in main
    assert "data-requires-js" not in response.text
    assert_no_inline_style_or_script(response.text)


@pytest.mark.parametrize("language", ["en-US", "es-MX"])
async def test_about_lists_its_sections_each_linked_to_its_heading(main_app, language):
    """ "On this page" names every h2 and h3 of the page after it, outside the
    rendered bibliography (whose own headings are the design references' file): the
    accessibility statement's h2 and h3 and the design section's h2, two levels
    deep, each link's text that of the heading it jumps to. A heading without an id
    has no link to match, and fails."""
    async with client_for(main_app) as client:
        response = await client.get(PAGE_ABOUT, headers={"accept-language": language})
    main = _main(response.text)
    nav = re.search(r'<nav class="toc" aria-labelledby="h-on-this-page">(.*?)</nav>', main, re.S)
    assert nav is not None
    links = re.findall(r'<a href="#([^"]+)">(.*?)</a>', nav.group(1), re.S)
    after, bibliographies = re.subn(
        r'<div class="markdown" lang="en" data-bibliography="rendered">(?:(?!<div).)*?</div>',
        "",
        main.split("</nav>", 1)[1],
        flags=re.S,
    )
    assert bibliographies == 1
    headings = [
        (level, anchor.group(1) if anchor else None, text)
        for level, attributes, text in re.findall(r"<h([23])([^>]*)>(.*?)</h\1>", after, re.S)
        for anchor in [re.search(r' id="([^"]+)"', attributes)]
    ]
    assert links == [(anchor, text) for _, anchor, text in headings]
    assert [anchor for _, anchor, _ in headings] == [
        "h-accessibility",
        "h-pages-covered",
        "h-technologies",
        "h-not-covered",
        "h-time-limits",
        "h-report",
        "h-design",
    ]
    nested = nav.group(1).split("<ul>")[2].split("</ul>")[0]
    assert re.findall(r'href="#([^"]+)"', nested) == [
        anchor for level, anchor, _ in headings if level == "3"
    ]


async def test_about_takes_its_limits_from_the_values_that_set_them(main_app, monkeypatch):
    from datetime import timedelta

    from qiita_control_plane.pages import rendering

    monkeypatch.setattr(rendering, "BROWSER_SESSION_LIFETIME", timedelta(hours=5))
    monkeypatch.setattr(rendering, "BROWSER_SESSION_IDLE_LIMIT", timedelta(minutes=12))
    main_app.state.settings = page_settings(auth_handoff_freshness_seconds=45)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_ABOUT)
    assert "at most 5 hours" in response.text
    assert "After 12 minutes without activity" in response.text
    assert "within 45 seconds" in response.text


def test_the_enforced_limits_are_whole_units_as_the_pages_print_them():
    """The pages print the session's lifetime in hours and the idle limit and its
    warning in minutes; `whole_units` refuses a value those units would shorten."""
    from datetime import timedelta

    from qiita_control_plane.pages.rendering import IDLE_WARNING_LEAD, whole_units

    hour, minute = timedelta(hours=1), timedelta(minutes=1)
    assert whole_units(BROWSER_SESSION_LIFETIME, hour) * hour == BROWSER_SESSION_LIFETIME
    for limit in (BROWSER_SESSION_IDLE_LIMIT, IDLE_WARNING_LEAD):
        assert whole_units(limit, minute) * minute == limit
    with pytest.raises(ValueError, match="not a whole number"):
        whole_units(timedelta(minutes=90), hour)


def test_the_session_limits_stay_within_the_nist_ones_the_bibliography_cites():
    """`docs/web-ui-bibliography.md` says both limits are within NIST SP 800-63B-4's
    reauthentication limits at AAL2; raising either past them fails here."""
    from datetime import timedelta

    assert timedelta(hours=24) >= BROWSER_SESSION_LIFETIME
    assert timedelta(hours=1) >= BROWSER_SESSION_IDLE_LIMIT


async def test_about_without_the_bibliography_still_shows_the_statement(main_app, tmp_path, caplog):
    main_app.state.bibliography_path = tmp_path / "absent.md"
    with caplog.at_level(logging.ERROR, logger=bibliography_module.__name__):
        async with client_for(main_app) as client:
            response = await client.get(PAGE_ABOUT)
    assert response.status_code == 200
    assert 'data-bibliography="unavailable"' in response.text
    assert 'id="h-accessibility"' in response.text
    assert str(tmp_path / "absent.md") in caplog.text


async def test_about_shows_raw_html_in_the_bibliography_as_text(main_app, tmp_path):
    source = tmp_path / "bibliography.md"
    source.write_text("# Refs\n\n<script>alert(1)</script>\n\n<b>bold</b> text\n")
    main_app.state.bibliography_path = source
    async with client_for(main_app) as client:
        response = await client.get(PAGE_ABOUT)
    design = _main(response.text).split('id="h-design"')[1]
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in design
    assert "&lt;b&gt;bold&lt;/b&gt;" in design
    assert "<script>alert" not in response.text
    assert "<h3>Refs</h3>" in design and "<h1>Refs" not in design


def test_the_bibliography_is_read_once_and_kept(tmp_path):
    from fastapi import FastAPI

    source = tmp_path / "b.md"
    source.write_text("one")
    app = FastAPI()
    app.state.bibliography_path = source
    first = load_app_bibliography(app)
    source.write_text("two")
    assert load_app_bibliography(app) is first
    assert isinstance(first, Bibliography) and "one" in first.html


def test_without_an_override_the_bibliography_is_read_from_the_deployed_path(monkeypatch):
    from fastapi import FastAPI

    read = []
    monkeypatch.setattr(
        bibliography_module,
        "load_bibliography",
        lambda path: read.append(path) or BibliographyUnavailable(detail="x", path=str(path)),
    )
    load_app_bibliography(FastAPI())
    assert read == [BIBLIOGRAPHY_PATH]


def test_an_unreadable_bibliography_names_the_open_error(tmp_path):
    directory = tmp_path / "a-directory.md"
    directory.mkdir()
    result = load_bibliography(directory)
    assert isinstance(result, BibliographyUnavailable)
    assert "IsADirectoryError" in result.detail


# ---------- terms ----------


async def test_the_terms_render_their_markdown(main_app, api_stub):
    api_stub.answers[("GET", URL_TERMS)] = _ok(
        {
            "version": "v1",
            "terms_url": "https://x/terms",
            "terms": "## 1. Description\n\nSee <https://example.org>.\n\n<script>x</script>",
            "abs_statement": "ABS *statement*.",
            "data_user_notice": "Notice.",
        }
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_TERMS)
    main = _main(response.text)
    assert "<h2>1. Description</h2>" in main
    assert '<a href="https://example.org">https://example.org</a>' in main
    assert "<em>statement</em>" in main
    assert "&lt;script&gt;x&lt;/script&gt;" in main


async def test_the_packaged_terms_render_as_prose_with_no_code_block(main_app, api_stub):
    """A line indented four spaces after a blank line is a Markdown code block, which
    shows legal text as code in a box that does not wrap."""
    terms = load_terms(packaged_terms_file())
    assert isinstance(terms, Terms), terms
    api_stub.answers[("GET", URL_TERMS)] = _ok(
        {
            "version": terms.version,
            "terms_url": "https://x/terms",
            "terms": terms.body,
            "abs_statement": terms.abs_statement,
            "data_user_notice": terms.data_user_notice,
        }
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_TERMS)
    assert response.status_code == 200, response.text
    main = _main(response.text)
    assert "<pre" not in main and "<code" not in main
    assert "<p>i. protected health information" in main


def test_the_deployed_path_and_the_verify_marker_match_the_deploy_scripts():
    """activate.sh copies the file to `BIBLIOGRAPHY_PATH`, and verify-deploy's
    `about` row looks for the marker the About template writes when it rendered."""
    import re

    from qiita_control_plane.pages.rendering import TEMPLATES_DIR

    from .conftest import REPO_BIBLIOGRAPHY

    deploy = REPO_BIBLIOGRAPHY.parents[1] / "deploy"
    assert f" {BIBLIOGRAPHY_PATH}\n" in (deploy / "activate.sh").read_text()
    common = (deploy / "_common.sh").read_text()
    marker = re.search(r"^ABOUT_BIBLIOGRAPHY_RENDERED='(.*)'$", common, re.M)
    assert marker is not None
    assert marker.group(1) in (TEMPLATES_DIR / "about.html").read_text()


def _deploy_common() -> str:
    from .conftest import REPO_BIBLIOGRAPHY

    return (REPO_BIBLIOGRAPHY.parents[1] / "deploy" / "_common.sh").read_text()


def _common_value(name: str) -> str:
    import re

    match = re.search(rf"^{name}=(?:'(.*)'|(\S+))$", _deploy_common(), re.M)
    assert match is not None, name
    return match.group(1) if match.group(1) is not None else match.group(2)


async def test_the_es_mx_verify_marker_is_on_the_page_in_es_mx_only(main_app):
    """verify-deploy's `es-mx` row fetches its page with `Accept-Language: es-MX` and
    looks for ES_MX_PAGE_MARKER; the same page in en-US does not carry it."""
    marker = _common_value("ES_MX_PAGE_MARKER")
    page = _common_value("VERIFY_PAGE")
    assert page == PAGE_ABOUT
    async with client_for(main_app) as client:
        es = await client.get(page, headers={"accept-language": "es-MX"})
        en = await client.get(page, headers={"accept-language": "en-US"})
    assert es.status_code == 200 and en.status_code == 200
    assert marker in es.text
    assert marker not in en.text


def test_nginx_serves_the_static_directory_that_the_app_mounts():
    """deploy/nginx/qiita.conf's static location takes the app's STATIC_PATH and
    aliases the deployed copy of the package's static directory, and the file
    verify-deploy's `nginx-static` row fetches is in it, as a stylesheet."""
    import re

    from qiita_control_plane.main import _STATIC_DIR
    from qiita_control_plane.root_paths import STATIC_PATH

    from .conftest import REPO_BIBLIOGRAPHY

    conf = (REPO_BIBLIOGRAPHY.parents[1] / "deploy" / "nginx" / "qiita.conf").read_text()
    location = rf"(?m)^\s*location \^~ {re.escape(STATIC_PATH)}/ \{{\n\s*alias (\S+);"
    (alias,) = re.findall(location, conf)
    package = _STATIC_DIR.parent
    assert alias == f"/opt/qiita/control-plane/src/{package.name}/{_STATIC_DIR.name}/"
    static_file = _common_value("VERIFY_STATIC_FILE")
    assert static_file.startswith(f"{STATIC_PATH}/") and static_file.endswith(".css")
    assert (_STATIC_DIR / static_file.removeprefix(f"{STATIC_PATH}/")).is_file()
