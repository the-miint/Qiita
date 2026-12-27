"""The Settings page's profile form and `POST /settings/profile`, against stubbed
in-process API answers: what each field sends, the unchanged round trip, refusals,
and the states in which nothing is saved."""

import html as html_module
import re
from urllib.parse import parse_qsl, urlencode

import pytest
from qiita_common.api_paths import URL_AUTH_LOGIN, URL_USER_ME
from qiita_common.page_paths import PAGE_SETTINGS, PAGE_SETTINGS_PROFILE
from starlette.datastructures import FormData

from qiita_control_plane.pages.api_client import ApiAnswer
from qiita_control_plane.pages.locations import terms_prompt_location
from qiita_control_plane.pages.names import CSRF_FORM_FIELD, PROFILE_TEXT_FIELDS
from qiita_control_plane.pages.session import PageViewer
from qiita_control_plane.pages.settings import (
    _MAX_PROFILE_FIELDS,
    _PROFILE_FORM_FIELDS,
    PROFILE_TEXT_FIELD_FORMS,
    profile_update,
)

from .conftest import SESSION_CSRF, SESSION_TOKEN, client_for, stub_session

_FORM = {"content-type": "application/x-www-form-urlencoded"}

_PROFILE = {
    "ui_language": "",
    "ui_color_scheme": "",
    "ui_density": "",
    "ui_show_cli_commands": False,
    "display_name": "Ada",
    "email": "ada@example.org",
    "affiliation": "UCSD",
    "address": "9500 Gilman",
    "phone": "555-0001",
    "orcid": "0000-0002-1825-0097",
    "receive_processing_emails": True,
}


def _form(**fields: str | list[str]) -> FormData:
    items: list[tuple[str, str]] = []
    for name, value in fields.items():
        for one in value if isinstance(value, list) else [value]:
            items.append((name, one))
    return FormData(items)


def _shown_form_fields(html: str) -> list[tuple[str, str]]:
    """Every field the profile form posts, in order, with its value as a browser sends
    it: the checkbox's value only when checked; a `<textarea>`'s content without the
    one line break HTML drops after the start tag; every line break as CRLF (the
    encoding headless Chrome sent for this form, `_CHROME_BODY`)."""
    form = html.split(f'action="{PAGE_SETTINGS_PROFILE}"', 1)[1].split("</form>", 1)[0]
    fields = []
    for tag in re.findall(r"<input [^>]*>|<textarea [^>]*>", form):
        name = re.search(r'name="([^"]*)"', tag).group(1)
        if tag.startswith("<textarea"):
            content = form.split(tag, 1)[1].split("</textarea>", 1)[0]
            value = content.removeprefix("\n")
        else:
            value = re.search(r'value="([^"]*)"', tag, re.S).group(1)
        if 'type="checkbox"' in tag and " checked" not in tag:
            continue
        value = html_module.unescape(value).replace("\r\n", "\n").replace("\n", "\r\n")
        fields.append((name, value))
    return fields


def test_a_form_sent_unchanged_sends_nothing():
    assert (
        profile_update(
            _form(
                affiliation="UCSD",
                shown_affiliation="UCSD",
                orcid="",
                shown_orcid="",
                receive_processing_emails=["false", "true"],
                shown_receive_processing_emails="true",
            )
        )
        == {}
    )


def test_a_blank_orcid_sends_null_and_a_blank_text_field_sends_empty():
    update = profile_update(
        _form(
            orcid="  ",
            shown_orcid="0000-0002-1825-0097",
            affiliation="",
            shown_affiliation="UCSD",
            address="",
            shown_address="",
        )
    )
    assert update == {"orcid": None, "affiliation": ""}


def test_a_changed_orcid_is_sent_without_its_spaces():
    update = profile_update(_form(orcid=" 0000-0001-2345-6789 ", shown_orcid=""))
    assert update == {"orcid": "0000-0001-2345-6789"}


@pytest.mark.parametrize(
    ("sent", "shown", "expected"),
    [
        (["false"], "true", {"receive_processing_emails": False}),
        (["false", "true"], "false", {"receive_processing_emails": True}),
        (["false"], "false", {}),
        (["false", "true"], None, {"receive_processing_emails": True}),
    ],
)
def test_the_processing_emails_box_is_sent_only_when_changed(sent, shown, expected):
    fields: dict[str, str | list[str]] = {"receive_processing_emails": sent}
    if shown is not None:
        fields["shown_receive_processing_emails"] = shown
    assert profile_update(_form(**fields)) == expected


def test_a_field_whose_shown_value_is_missing_counts_as_changed():
    assert profile_update(_form(phone="555")) == {"phone": "555"}


async def test_the_rendered_form_submitted_unchanged_changes_nothing(main_app, as_viewer, api_stub):
    as_viewer(stub_session(profile=_PROFILE))
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS)
        fields = _shown_form_fields(page.text)
        response = await client.post(
            PAGE_SETTINGS_PROFILE, content=urlencode(fields), headers=_FORM
        )

    assert (CSRF_FORM_FIELD, SESSION_CSRF) in fields
    assert ("orcid", "0000-0002-1825-0097") in fields
    assert response.status_code == 303
    assert response.headers["location"] == f"{PAGE_SETTINGS}?profile=unchanged"
    assert not api_stub.calls_to("PATCH", URL_USER_ME)


async def test_a_changed_form_patches_only_what_changed(main_app, as_viewer, api_stub):
    as_viewer(stub_session(profile=_PROFILE))
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(200, _PROFILE)
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS)
        fields = [
            (name, "" if name == "orcid" else value)
            for name, value in _shown_form_fields(page.text)
        ]
        response = await client.post(
            PAGE_SETTINGS_PROFILE, content=urlencode(fields), headers=_FORM
        )
        saved = await client.get(response.headers["location"])
    assert response.status_code == 303
    assert response.headers["location"] == f"{PAGE_SETTINGS}?profile=saved"
    (call,) = api_stub.calls_to("PATCH", URL_USER_ME)
    assert call["json"] == {"orcid": None}
    assert call["token"] == SESSION_TOKEN
    assert "Profile saved." in saved.text


async def test_a_refused_save_shows_the_reason_and_keeps_what_was_typed(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(profile=_PROFILE))
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(
        422,
        {"detail": [{"loc": ["body", "orcid"], "msg": "String should match pattern", "type": "x"}]},
    )
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS_PROFILE,
            data={
                CSRF_FORM_FIELD: SESSION_CSRF,
                "orcid": "not-an-orcid",
                "shown_orcid": "0000-0002-1825-0097",
            },
            headers=_FORM,
        )
    assert response.status_code == 422
    assert (
        "An ORCID iD is four groups of four characters joined by hyphens, digits except that"
        " the last may be an X, such as 0000-0002-1825-0097." in response.text
    )
    assert "orcid: String should match pattern" in response.text
    assert 'name="orcid" value="not-an-orcid"' in response.text
    # The shown value stays the one the user's form showed.
    assert 'name="shown_orcid" value="0000-0002-1825-0097"' in response.text
    # The header's forms return to Settings, which a GET reaches; the profile path
    # answers only a post.
    assert set(re.findall(r'name="return_to" value="([^"]*)"', response.text)) == {PAGE_SETTINGS}


async def test_nothing_is_saved_while_the_profile_could_not_be_read(main_app, as_viewer, api_stub):
    viewer = stub_session(profile=_PROFILE)
    as_viewer(PageViewer(session=viewer.session, profile=None))
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS_PROFILE,
            data={CSRF_FORM_FIELD: SESSION_CSRF, "phone": "1", "shown_phone": "2"},
            headers=_FORM,
        )
        page = await client.get(PAGE_SETTINGS)
    assert response.status_code == 503
    assert not api_stub.calls_to("PATCH", URL_USER_ME)
    assert PAGE_SETTINGS_PROFILE not in page.text


async def test_the_profile_form_needs_an_accepted_session(main_app, as_viewer, api_stub):
    async with client_for(main_app) as client:
        anonymous = await client.get(PAGE_SETTINGS)
        refused = await client.post(PAGE_SETTINGS_PROFILE, data={"x": "1"}, headers=_FORM)
    assert PAGE_SETTINGS_PROFILE not in anonymous.text
    assert refused.status_code == 403
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS_PROFILE, data={CSRF_FORM_FIELD: SESSION_CSRF}, headers=_FORM
        )
    assert response.status_code == 303
    assert response.headers["location"] == terms_prompt_location(None)
    assert URL_AUTH_LOGIN not in response.headers["location"]


# The body headless Chrome posted for the rendered form of `_MULTILINE_PROFILE`
# (`<textarea>` text fields, hidden `shown_` fields), captured from an echo server.
_CHROME_BODY = (
    "csrf_token=" + SESSION_CSRF + "&affiliation=%0D%0ALab+of+%3CSoil%3E+%26+Water"
    "&shown_affiliation=%0D%0ALab+of+%3CSoil%3E+%26+Water"
    "&address=Line+one%0D%0ALine+two%0D%0ALine+three"
    "&shown_address=Line+one%0D%0ALine+two%0D%0ALine+three&phone=555-0001&shown_phone=555-0001"
    "&orcid=0000-0002-1825-0097&shown_orcid=0000-0002-1825-0097"
    "&receive_processing_emails=false&receive_processing_emails=true"
    "&shown_receive_processing_emails=true"
)
_MULTILINE_PROFILE = {
    **_PROFILE,
    "affiliation": "\nLab of <Soil> & Water",
    "address": "Line one\nLine two\r\nLine three",
}


def test_the_body_chrome_sends_for_an_unchanged_multiline_form_changes_nothing():
    assert profile_update(FormData(parse_qsl(_CHROME_BODY, keep_blank_values=True))) == {}


def test_line_breaks_compare_and_save_as_lf():
    assert profile_update(_form(address="a\r\nb", shown_address="a\nb")) == {}
    assert profile_update(_form(address="a\r\nb\r\nc", shown_address="a\nb")) == {
        "address": "a\nb\nc"
    }


async def test_every_text_field_is_a_textarea_that_keeps_a_leading_line_break(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(profile=_MULTILINE_PROFILE))
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS)
    form = page.text.split(f'action="{PAGE_SETTINGS_PROFILE}"', 1)[1].split("</form>", 1)[0]
    for name in PROFILE_TEXT_FIELDS:
        assert f'<textarea name="{name}"' in form, name
        assert f'<input type="text" name="{name}"' not in form, name
    # HTML drops one line break after `<textarea>`; the template writes one, so the
    # stored leading line break survives.
    assert (
        '<textarea name="affiliation" rows="2" autocomplete="organization"'
        ' aria-describedby="profile-required-help">\n\nLab of &lt;Soil&gt; &amp; Water</textarea>'
        in form
    )


def test_every_profile_text_field_has_a_label_rows_and_autocomplete_token():
    assert list(PROFILE_TEXT_FIELD_FORMS) == list(PROFILE_TEXT_FIELDS)


async def test_the_text_fields_carry_their_autocomplete_tokens_and_the_required_help(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(profile=_MULTILINE_PROFILE))
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS)
    form = page.text.split(f'action="{PAGE_SETTINGS_PROFILE}"', 1)[1].split("</form>", 1)[0]
    tokens = dict(re.findall(r'<textarea name="(\w+)"[^>]* autocomplete="([\w-]+)"', form))
    assert tokens == {"affiliation": "organization", "address": "street-address", "phone": "tel"}
    assert form.count('aria-describedby="profile-required-help"') == len(PROFILE_TEXT_FIELDS)
    assert (
        '<p id="profile-required-help" class="muted">Affiliation, address and phone are required'
        " to submit work. Leaving one blank stops submissions until it is filled in.</p>" in form
    )
    assert (
        "Four groups of four characters joined by hyphens, digits except that the last may be"
        " an X, such as 0000-0002-1825-0097." in form
    )


async def test_the_rendered_multiline_form_submitted_unchanged_changes_nothing(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(profile=_MULTILINE_PROFILE))
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS)
        fields = _shown_form_fields(page.text)
        response = await client.post(
            PAGE_SETTINGS_PROFILE, content=urlencode(fields), headers=_FORM
        )
    assert urlencode(fields) == _CHROME_BODY
    assert response.headers["location"] == f"{PAGE_SETTINGS}?profile=unchanged"
    assert not api_stub.calls_to("PATCH", URL_USER_ME)


async def test_the_rendered_form_sends_as_many_fields_as_the_limit_counts(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(profile=_PROFILE))
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS)
    assert len(_shown_form_fields(page.text)) == _PROFILE_FORM_FIELDS


@pytest.mark.parametrize(
    ("count", "refused"), [(_MAX_PROFILE_FIELDS, False), (_MAX_PROFILE_FIELDS + 1, True)]
)
async def test_a_profile_post_with_more_fields_than_the_limit_is_refused(
    main_app, as_viewer, api_stub, count, refused
):
    as_viewer(stub_session(profile=_PROFILE))
    fields = [(CSRF_FORM_FIELD, SESSION_CSRF)] + [("extra", str(n)) for n in range(count - 1)]
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS_PROFILE, content=urlencode(fields), headers=_FORM
        )
    assert (response.status_code == 400) is refused, response.status_code
    assert not api_stub.calls_to("PATCH", URL_USER_ME)
