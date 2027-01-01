"""Anonymous Settings: the preferences cookie, its CSRF value, and saving."""

import re
from http.cookies import SimpleCookie

import pytest
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from qiita_common.page_paths import PAGE_SETTINGS

from qiita_control_plane.auth.token import new_csrf_value
from qiita_control_plane.pages.locations import sign_in_location
from qiita_control_plane.pages.names import CSRF_FORM_FIELD, PREFERENCES_COOKIE_NAME
from qiita_control_plane.pages.preferences import (
    PREFERENCES_COOKIE_MAX_AGE_SECONDS,
    Preferences,
    parse_preferences_cookie,
    preferences_cookie_value,
)
from qiita_control_plane.pages.rendering import asset_url, scheme_look

from .conftest import client_for, return_fields

_FORM = {"content-type": "application/x-www-form-urlencoded"}


def _set_cookie(response) -> SimpleCookie:
    headers = response.headers.get_list("set-cookie")
    assert len(headers) == 1, headers
    cookie = SimpleCookie()
    cookie.load(headers[0])
    assert PREFERENCES_COOKIE_NAME in cookie
    return cookie


def _hidden_csrf(html: str) -> str:
    match = re.search(rf'name="{CSRF_FORM_FIELD}" value="([^"]+)"', html)
    assert match, "no CSRF field in the form"
    return match.group(1)


def _assert_cookie_attributes(response) -> None:
    header = response.headers["set-cookie"]
    for attribute in ("Secure", "HttpOnly", "Path=/", "SameSite=lax"):
        assert attribute in header, header
    assert f"Max-Age={PREFERENCES_COOKIE_MAX_AGE_SECONDS}" in header
    assert "Domain" not in header


async def test_get_sets_the_cookie_with_a_csrf_value_the_form_echoes(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS)
    assert response.status_code == 200
    _assert_cookie_attributes(response)
    stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
    assert stored.csrf_value is not None
    assert _hidden_csrf(response.text) == stored.csrf_value
    assert response.headers["cache-control"] == "no-store"


async def test_get_keeps_a_cookie_that_has_a_csrf_value(main_app):
    value = preferences_cookie_value(Preferences(csrf_value=new_csrf_value()))
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, value)
        response = await client.get(PAGE_SETTINGS)
    assert "set-cookie" not in response.headers
    assert _hidden_csrf(response.text) == parse_preferences_cookie(value).csrf_value


async def test_get_adds_a_csrf_value_to_a_cookie_without_one_and_keeps_its_choices(main_app):
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "scheme:dark|density:compact|csrf:short")
        response = await client.get(PAGE_SETTINGS)
    stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
    assert stored.color_scheme == "dark" and stored.density == "compact"
    assert stored.csrf_value is not None and stored.csrf_value != "short"


async def _post(client, data: dict[str, str]):
    return await client.post(PAGE_SETTINGS, data=data, headers=_FORM)


async def test_post_with_the_matching_value_saves_and_redirects(main_app):
    async with client_for(main_app) as client:
        csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        response = await _post(
            client,
            {
                CSRF_FORM_FIELD: csrf,
                "language": "es-MX",
                "color_scheme": "high_contrast",
                "density": "compact",
            },
        )
        assert response.status_code == 303
        assert response.headers["location"] == f"{PAGE_SETTINGS}?saved=true"
        _assert_cookie_attributes(response)
        stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
        assert (stored.language, stored.color_scheme, stored.density) == (
            "es-MX",
            "high_contrast",
            "compact",
        )
        assert stored.csrf_value == csrf
        page = await client.get(response.headers["location"])
    assert '<html lang="es-MX" data-scheme="high_contrast" data-density="compact">' in page.text
    assert (
        '<div id="live" class="live" role="status" aria-live="polite">'
        "<p>Configuración guardada.</p></div>"
    ) in page.text


_FORM_AGAIN = "Nothing was saved, because the form was out of date."


@pytest.mark.parametrize("submitted", [None, "", "wrong-value", "z" * 43])
async def test_post_without_the_matching_value_is_refused_and_shows_the_form_again(
    main_app, submitted
):
    """With the cookie holding a value, a post carrying another (or none) saves
    nothing and gets the form again, carrying the cookie's value."""
    async with client_for(main_app) as client:
        cookie_csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        form = {"color_scheme": "dark"}
        if submitted is not None:
            form[CSRF_FORM_FIELD] = submitted
        response = await _post(client, form)
    assert response.status_code == 403
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["cache-control"] == "no-store"
    assert _FORM_AGAIN in response.text
    assert "<h1>Settings</h1>" in response.text
    assert _hidden_csrf(response.text) == cookie_csrf
    assert 'data-scheme="system"' in response.text
    assert "set-cookie" not in response.headers
    # The header's sign-in link and language switch return to Settings.
    assert f'<a class="btn" href="{sign_in_location(PAGE_SETTINGS)}">Sign in</a>' in response.text
    assert return_fields(response.text) == {PAGE_SETTINGS}


async def test_two_pages_loaded_before_the_cookie_existed_recover_with_one_more_submit(main_app):
    """Two tabs load with no cookie; each mints a value and the browser keeps the
    second's cookie. The first tab's post is refused with the form again; posting
    that form succeeds."""
    async with client_for(main_app) as client:
        tab_a = await client.get("/")
        client.cookies.clear()
        tab_b = await client.get(PAGE_SETTINGS)
        assert _hidden_csrf(tab_a.text) != _hidden_csrf(tab_b.text)
        refused = await _post(
            client,
            {CSRF_FORM_FIELD: _hidden_csrf(tab_a.text), "language": "es-MX", "return_to": "/"},
        )
        assert refused.status_code == 403
        assert _FORM_AGAIN in refused.text
        assert "set-cookie" not in refused.headers
        again = await _post(
            client, {CSRF_FORM_FIELD: _hidden_csrf(refused.text), "language": "es-MX"}
        )
    assert again.status_code == 303
    assert parse_preferences_cookie(_set_cookie(again)[PREFERENCES_COOKIE_NAME].value).language == (
        "es-MX"
    )


async def test_post_without_the_cookie_is_refused(main_app):
    """A post from another site carries a value it made up, and no cookie of this
    site's the server can match it to."""
    async with client_for(main_app) as client:
        response = await _post(client, {CSRF_FORM_FIELD: new_csrf_value(), "density": "compact"})
    assert response.status_code == 403


async def test_values_outside_the_allowed_sets_save_as_unset(main_app):
    async with client_for(main_app) as client:
        csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        response = await _post(
            client,
            {CSRF_FORM_FIELD: csrf, "language": "fr-FR", "color_scheme": "neon", "density": "x"},
        )
    assert response.status_code == 303
    stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
    assert (stored.language, stored.color_scheme, stored.density) == ("", "", "")


async def test_a_cookie_value_outside_the_allowed_sets_reads_as_unset_when_rendering(main_app):
    async with client_for(main_app) as client:
        client.cookies.set(
            PREFERENCES_COOKIE_NAME, f"scheme:neon|density:huge|csrf:{new_csrf_value()}"
        )
        response = await client.get(PAGE_SETTINGS)
    assert 'data-scheme="system" data-density="comfortable"' in response.text


async def test_a_wrong_saved_query_answers_the_422_page(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS, params={"saved": "maybe"})
    assert response.status_code == 422
    assert response.headers["content-type"].startswith("text/html")


def test_the_cookie_value_round_trips():
    original = Preferences(
        language=UiLanguage.ES_MX,
        color_scheme=UiColorScheme.CLASSIC,
        density=UiDensity.COMPACT,
        csrf_value=new_csrf_value(),
    )
    value = preferences_cookie_value(original)
    assert (
        SimpleCookie(f"{PREFERENCES_COOKIE_NAME}={value}")[PREFERENCES_COOKIE_NAME].value == value
    )
    assert parse_preferences_cookie(value) == original


def _checked(html: str, field: str) -> list[str]:
    return re.findall(rf'name="{field}" value="([^"]*)"[^>]* checked', html)


async def test_with_nothing_stored_the_unset_choices_are_preselected(main_app):
    """Language: "Match my browser" even when `Accept-Language` picks es-MX;
    density: "Default"."""
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS, headers={"accept-language": "es"})
    assert _checked(response.text, "language") == [""]
    assert _checked(response.text, "density") == [""]
    assert _checked(response.text, "color_scheme") == [""]
    assert "Usar el idioma del navegador" in response.text
    assert "Predeterminada" in response.text


async def test_saving_an_unchanged_form_stores_no_language_or_density(main_app):
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS, headers={"accept-language": "es"})
        form = {
            CSRF_FORM_FIELD: _hidden_csrf(page.text),
            "language": _checked(page.text, "language")[0],
            "color_scheme": _checked(page.text, "color_scheme")[0],
            "density": _checked(page.text, "density")[0],
        }
        response = await _post(client, form)
        assert response.status_code == 303
        stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
        assert (stored.language, stored.density) == (UiLanguage.UNSET, UiDensity.UNSET)
        # The browser's language still decides.
        follow = await client.get(PAGE_SETTINGS, headers={"accept-language": "en"})
    assert '<html lang="en-US"' in follow.text


async def test_a_stored_language_can_be_set_back_to_unset(main_app):
    async with client_for(main_app) as client:
        csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        await _post(client, {CSRF_FORM_FIELD: csrf, "language": "es-MX", "density": "compact"})
        stored_page = await client.get(PAGE_SETTINGS, headers={"accept-language": "en"})
        assert '<html lang="es-MX"' in stored_page.text
        assert _checked(stored_page.text, "language") == ["es-MX"]
        assert _checked(stored_page.text, "density") == ["compact"]
        response = await _post(client, {CSRF_FORM_FIELD: csrf, "language": "", "density": ""})
        stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
        assert (stored.language, stored.density) == (UiLanguage.UNSET, UiDensity.UNSET)
        page = await client.get(PAGE_SETTINGS, headers={"accept-language": "en"})
    assert '<html lang="en-US"' in page.text
    assert _checked(page.text, "language") == [""]


async def test_each_choice_carries_what_the_page_takes_from_it(main_app):
    """For `settings_preview.js`: each color scheme's `data-scheme`, color-scheme
    meta and logos, as a page with that scheme renders them, and each density's
    `data-density`; the reset button, and the line the script shows."""
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS)
    body = response.text
    settings = main_app.state.settings
    for option in UiColorScheme:
        look = scheme_look(option)
        radio = re.search(rf'<input type="radio" name="color_scheme" value="{option}"[^>]*>', body)
        assert radio is not None, option
        assert (
            f'data-scheme="{look.scheme}" data-color-scheme-meta="{look.color_scheme_meta}"'
            f' data-logo="{asset_url(settings, look.logo)}"'
            f' data-logo-dark-device="{asset_url(settings, look.logo_dark_device)}"'
        ) in radio.group(0)
    densities = re.findall(r'name="density" value="([^"]*)" data-density="([^"]*)"', body)
    assert densities == [
        ("", "comfortable"),
        ("comfortable", "comfortable"),
        ("compact", "compact"),
    ]
    form = body.split('<form id="interface-settings"', 1)[1].split("</form>", 1)[0]
    assert '<button type="reset" class="btn">Undo</button>' in form
    assert '<p id="settings-preview-help" class="muted" hidden>' in body
    assert f'<script src="{asset_url(settings, "pages/settings_preview.js")}"></script>' in body


async def test_every_page_carries_the_language_switch(main_app):
    async with client_for(main_app) as client:
        response = await client.get("/", params={"x": "1"}, headers={"accept-language": "es"})
    body = response.text
    form = body.split('<form class="language-switch"', 1)[1].split("</form>", 1)[0]
    assert f'action="{PAGE_SETTINGS}"' in form
    assert 'name="return_to" value="/?x=1"' in form
    stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
    assert f'name="{CSRF_FORM_FIELD}" value="{stored.csrf_value}"' in form
    assert re.findall(r'<button type="submit" name="language" value="([^"]+)"', form) == [
        "en-US",
        "es-MX",
    ]
    pressed = 'value="es-MX" lang="es-MX" aria-pressed="true"><span aria-hidden="true">🇲🇽</span>'
    assert pressed in form
    assert form.count("aria-pressed") == 1
    assert response.headers["cache-control"] == "no-store"


async def test_a_pages_return_paths_leave_out_the_notice_of_an_earlier_post(main_app):
    """Settings opened with its notice (`?saved=true`) returns to itself without it,
    from the language switch and the sign-in link (`return_path.return_path_to`)."""
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS, params={"saved": "true", "x": "1"})
    assert "Settings saved." in response.text
    assert return_fields(response.text) == {f"{PAGE_SETTINGS}?x=1"}
    sign_in = sign_in_location(f"{PAGE_SETTINGS}?x=1")
    assert f'<a class="btn" href="{sign_in}">Sign in</a>' in response.text


async def test_an_error_page_gives_a_visitor_without_a_csrf_value_no_switch_or_cookie(main_app):
    async with client_for(main_app) as client:
        response = await client.get("/no-such-page")
    assert response.status_code == 404
    assert "language-switch" not in response.text
    assert "set-cookie" not in response.headers


async def test_the_language_switch_saves_only_the_language_and_returns(main_app):
    async with client_for(main_app) as client:
        csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        await _post(client, {CSRF_FORM_FIELD: csrf, "color_scheme": "dark", "density": "compact"})
        response = await _post(
            client, {CSRF_FORM_FIELD: csrf, "language": "es-MX", "return_to": "/?x=1"}
        )
        assert response.status_code == 303
        assert response.headers["location"] == "/?x=1"
        stored = parse_preferences_cookie(_set_cookie(response)[PREFERENCES_COOKIE_NAME].value)
        assert (stored.language, stored.color_scheme, stored.density) == (
            "es-MX",
            "dark",
            "compact",
        )
        page = await client.get("/")
    assert '<html lang="es-MX" data-scheme="dark" data-density="compact">' in page.text


async def test_the_language_switch_without_the_csrf_value_is_refused(main_app):
    async with client_for(main_app) as client:
        await client.get(PAGE_SETTINGS)
        response = await _post(client, {"language": "es-MX", "return_to": "/"})
    assert response.status_code == 403


@pytest.mark.parametrize(
    "return_to",
    [
        "//evil.example/",
        "/\\evil.example/",
        "\\\\evil.example",
        "/%2F/evil.example/",
        "/%2f%2fevil.example",
        "/%5Cevil.example",
        "/%252F%252Fevil.example",
        "https://evil.example/",
        "evil.example",
        "",
        "/\tevil",
        "/%0d%0aSet-Cookie:x=1",
        "/api/v1/terms",
        "/" + "a" * 2048,
    ],
)
async def test_a_return_path_off_this_site_falls_back_to_settings(main_app, return_to):
    async with client_for(main_app) as client:
        csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        response = await _post(
            client, {CSRF_FORM_FIELD: csrf, "language": "es-MX", "return_to": return_to}
        )
    assert response.status_code == 303
    assert response.headers["location"] == f"{PAGE_SETTINGS}?saved=true"


@pytest.mark.parametrize("return_to", ["/", "/settings", "/study/QS1?after=QS5", "/no-such-page"])
async def test_a_same_site_page_path_is_returned_to(main_app, return_to):
    async with client_for(main_app) as client:
        csrf = _hidden_csrf((await client.get(PAGE_SETTINGS)).text)
        response = await _post(
            client, {CSRF_FORM_FIELD: csrf, "language": "en-US", "return_to": return_to}
        )
    assert response.headers["location"] == return_to


def test_every_enum_member_has_a_label():
    """A member added to an enum without a label fails here, not as a 500 on the page."""
    from qiita_control_plane.languages import INTERFACE_LANGUAGES
    from qiita_control_plane.pages.i18n import page_language
    from qiita_control_plane.pages.rendering import language_flag
    from qiita_control_plane.pages.settings import color_scheme_label, density_label

    with page_language(UiLanguage.EN_US):
        for scheme in UiColorScheme:
            assert color_scheme_label(scheme)
        for density in UiDensity:
            assert density_label(density)
    for language in INTERFACE_LANGUAGES:
        assert language_flag(language)
