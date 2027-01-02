"""Settings: language, color scheme and density, and, for a signed-in user, whether
pages show the matching `qiita` command.

Where they are kept (`_save`, the one save point for the Settings form and the
header's language switch): a signed-in user who has accepted the terms keeps them
in their profile, written through `PATCH /user/me`; anyone else (no session, or a
session whose user has not yet accepted) in the preferences cookie
(`pages.preferences`). Signing in and a signed-in save do not write the cookie;
the cookie fills the profile's empty settings once (`pages.session`).

The pages' CSRF check (`pages.csrf`) has passed before the POST runs: an anonymous
form echoes the cookie's random value, which every page sets when it has none
(`rendering.render_page`); a session's form echoes the session's. An anonymous
form refused with a value other than the cookie's gets the form again
(`render_form_again`). The POST saves
the choices and redirects: back to Settings with a "saved" notice, or, for the
header's language switch, to the page it was sent from.

Each setting offers an unset choice, preselected when nothing is stored, and saved
as `''`: the language then follows the browser's `Accept-Language`, and the density
is Comfortable.

A signed-in user also gets a profile section: the profile fields `PATCH /user/me`
takes (affiliation, address, phone, ORCID iD, processing emails), which
`POST /settings/profile` saves (`profile_update` says what each field sends). It
shows and saves only where the Settings form does: not while the profile could not
be read.

A signed-in user gets the page without the forms in two states, each with its own
notice:
- the profile could not be read (`session.PageViewer.profile` is None): a POST
  saves nothing, since the values it would preselect or write are not the stored
  ones;
- the once-only fill answered 409 and the profile could not be read again
  (`session.PageViewer.stamped_unread`). This state belongs to one request: a
  POST whose own fill answered 409 and whose own re-read failed writes only the
  fields it sends (`_save` says why). A POST sent from this page is a new request
  and reads the profile again (`_render` says why the page shows no form).
"""

from dataclasses import dataclass
from enum import StrEnum
from typing import assert_never

from fastapi import Query
from markupsafe import Markup
from qiita_common.api_paths import URL_USER_ME
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from qiita_common.page_paths import PAGE_SETTINGS, PAGE_SETTINGS_PROFILE
from starlette.datastructures import FormData
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from ..languages import INTERFACE_LANGUAGES
from .access import PageAccess
from .api_client import call_api
from .csrf import refused_form_answer
from .forms import read_page_form
from .i18n import gettext_noop, page_language, page_text, resolve_page_language
from .names import (
    FIELD_COLOR_SCHEME,
    FIELD_DENSITY,
    FIELD_LANGUAGE,
    FIELD_ORCID,
    FIELD_RECEIVE_PROCESSING_EMAILS,
    FIELD_RETURN_TO,
    FIELD_SHOW_CLI_COMMANDS,
    PROFILE_QUERY,
    PROFILE_TEXT_FIELDS,
    SAVED_QUERY,
    SHOWN_FIELD_PREFIX,
)
from .preferences import (
    Preferences,
    parse_color_scheme,
    parse_density,
    parse_language,
    read_preferences,
    set_preferences_cookie,
)
from .refusal import Refusal, server_text
from .rendering import (
    color_scheme_meta,
    density_attribute,
    language_flag,
    language_name,
    page_preferences,
    render_page,
    scheme_attribute,
    set_form_page,
)
from .return_path import safe_return_path
from .routing import page_router
from .session import (
    ANONYMOUS_VIEWER,
    PageViewer,
    cached_viewer,
    merge_preferences_once,
    session_ended,
)

router = page_router(PageAccess.PUBLIC)
# The profile form saves to the user's profile, so it needs a user who has accepted.
profile_router = page_router(PageAccess.SIGNED_IN)

# Where a save goes: Settings with its notice.
SAVED_LOCATION = f"{PAGE_SETTINGS}?{SAVED_QUERY}=true"

# The Settings form sends up to six fields (`csrf_token`, language, color scheme,
# density, and the CLI-command toggle's hidden "false" and checked "true"), the
# language switch three (`csrf_token`, language, return path); a post with more
# than this many is refused.
_MAX_FORM_FIELDS = 10

# The CLI-command toggle sends a hidden "false" and, when checked, a "true" after
# it; the last value wins. The profile form's processing-emails box does the same.
_TOGGLE_ON = "true"
_TOGGLE_OFF = "false"

# The profile form sends at most `csrf_token`, each text field and the ORCID iD with
# its shown value, and the processing-emails box's hidden "false", checked "true"
# and shown value. A post with more fields than that, plus two, is refused.
_PROFILE_FORM_FIELDS = 1 + 2 * (len(PROFILE_TEXT_FIELDS) + 1) + 3
_MAX_PROFILE_FIELDS = _PROFILE_FORM_FIELDS + 2

# Each profile text field's label (a message id), rows, and `autocomplete` token
# (one HTML defines, so a browser can fill the field: WCAG 1.3.5). Every text field
# is a `<textarea>`, since each may hold line breaks, which a one-line input drops
# on submit.
PROFILE_TEXT_FIELD_FORMS: dict[str, tuple[str, int, str]] = {
    "affiliation": (gettext_noop("Affiliation"), 2, "organization"),
    "address": (gettext_noop("Address"), 3, "street-address"),
    "phone": (gettext_noop("Phone"), 1, "tel"),
}


class ProfileNotice(StrEnum):
    SAVED = "saved"
    UNCHANGED = "unchanged"


def color_scheme_label(option: UiColorScheme) -> Markup:
    match option:
        case UiColorScheme.UNSET:
            return page_text("Match my device")
        case UiColorScheme.LIGHT:
            return page_text("Light")
        case UiColorScheme.DARK:
            return page_text("Dark")
        case UiColorScheme.HIGH_CONTRAST:
            return page_text("High contrast")
        case UiColorScheme.CLASSIC:
            return page_text("Classic")
    assert_never(option)


def density_label(option: UiDensity) -> Markup:
    match option:
        case UiDensity.UNSET:
            return page_text("Default")
        case UiDensity.COMFORTABLE:
            return page_text("Comfortable")
        case UiDensity.COMPACT:
            return page_text("Compact")
    assert_never(option)


def _submitted_preferences(form: FormData, stored: Preferences) -> Preferences:
    """The choices a form saves: a field it carries, parsed; one it leaves out
    (the language switch sends only the language), the stored value."""

    return Preferences(
        language=(
            parse_language(form.get(FIELD_LANGUAGE)) if FIELD_LANGUAGE in form else stored.language
        ),
        color_scheme=(
            parse_color_scheme(form.get(FIELD_COLOR_SCHEME))
            if FIELD_COLOR_SCHEME in form
            else stored.color_scheme
        ),
        density=(
            parse_density(form.get(FIELD_DENSITY)) if FIELD_DENSITY in form else stored.density
        ),
        csrf_value=stored.csrf_value,
    )


def _profile_update(form: FormData, shown: Preferences | None) -> dict[str, object]:
    """The `PATCH /user/me` body a form saves: each field it carries, and, when
    `shown` is given, each of language, color scheme and density it leaves out (the
    header's language switch sends only the language) with the value from `shown`."""
    update: dict[str, object] = {}
    if shown is not None:
        update["ui_language"] = shown.language.value
        update["ui_color_scheme"] = shown.color_scheme.value
        update["ui_density"] = shown.density.value
    if FIELD_LANGUAGE in form:
        update["ui_language"] = parse_language(form.get(FIELD_LANGUAGE)).value
    if FIELD_COLOR_SCHEME in form:
        update["ui_color_scheme"] = parse_color_scheme(form.get(FIELD_COLOR_SCHEME)).value
    if FIELD_DENSITY in form:
        update["ui_density"] = parse_density(form.get(FIELD_DENSITY)).value
    if FIELD_SHOW_CLI_COMMANDS in form:
        update["ui_show_cli_commands"] = form.getlist(FIELD_SHOW_CLI_COMMANDS)[-1] == _TOGGLE_ON
    return update


def _shown(name: str) -> str:
    return f"{SHOWN_FIELD_PREFIX}{name}"


def _text(form: FormData, name: str) -> str | None:
    value = form.get(name)
    return value if isinstance(value, str) else None


def _lines(value: str | None) -> str | None:
    """`value` with every line break as `\\n`. A browser sends a `<textarea>`'s and a
    hidden input's line breaks as CRLF (HTML's form encoding), while a stored value
    may hold LF, so the form compares and saves the text in this one form."""
    return value.replace("\r\n", "\n").replace("\r", "\n") if value is not None else None


def profile_update(form: FormData) -> dict[str, object]:
    """The `PATCH /user/me` body the profile form saves. A field is sent only when the
    form carries it and its value differs from the one the form showed (its
    `shown_` field), so a form submitted unchanged sends nothing, and a field another
    request changed since the form was shown keeps that change unless this form
    changed it too. A field whose shown value is missing counts as changed.

    What each field sends when changed:
    - affiliation, address, phone: the text as typed, compared and sent with its line
      breaks as `\\n` (`_lines`); blank sends `''`, which the model accepts and
      stores (the columns are NOT NULL, `''` when empty).
    - ORCID iD: the text without surrounding spaces; blank sends null, which clears
      it (the one nullable profile column). Any other text must match
      `ORCID_PATTERN`, or the API answers 422.
    - processing emails: a check box, so it is never blank: on or off."""
    update: dict[str, object] = {}
    for name in PROFILE_TEXT_FIELDS:
        value = _lines(_text(form, name))
        if value is not None and value != _lines(_text(form, _shown(name))):
            update[name] = value
    orcid = _text(form, FIELD_ORCID)
    if orcid is not None and orcid != _text(form, _shown(FIELD_ORCID)):
        update[FIELD_ORCID] = orcid.strip() or None
    if FIELD_RECEIVE_PROCESSING_EMAILS in form:
        on = form.getlist(FIELD_RECEIVE_PROCESSING_EMAILS)[-1] == _TOGGLE_ON
        shown = _text(form, _shown(FIELD_RECEIVE_PROCESSING_EMAILS))
        if shown not in (_TOGGLE_ON, _TOGGLE_OFF) or on != (shown == _TOGGLE_ON):
            update[FIELD_RECEIVE_PROCESSING_EMAILS] = on
    return update


@dataclass(frozen=True)
class ProfileForm:
    """The values the profile form shows: the stored profile's, or after a refused
    save the ones the user sent, with the shown values of the form they sent."""

    display_name: str
    email: str
    values: dict[str, str]
    receive_processing_emails: bool
    shown: dict[str, str]


def _stored_profile_form(profile: dict[str, object]) -> ProfileForm:
    values = {name: str(profile.get(name) or "") for name in (*PROFILE_TEXT_FIELDS, FIELD_ORCID)}
    emails = profile.get(FIELD_RECEIVE_PROCESSING_EMAILS) is True
    return ProfileForm(
        display_name=str(profile.get("display_name") or ""),
        email=str(profile.get("email") or ""),
        values=values,
        receive_processing_emails=emails,
        shown={**values, FIELD_RECEIVE_PROCESSING_EMAILS: _TOGGLE_ON if emails else _TOGGLE_OFF},
    )


def _submitted_profile_form(form: FormData, stored: ProfileForm) -> ProfileForm:
    names = (*PROFILE_TEXT_FIELDS, FIELD_ORCID)
    return ProfileForm(
        display_name=stored.display_name,
        email=stored.email,
        values={name: _text(form, name) or "" for name in names},
        receive_processing_emails=(
            form.getlist(FIELD_RECEIVE_PROCESSING_EMAILS)[-1] == _TOGGLE_ON
            if FIELD_RECEIVE_PROCESSING_EMAILS in form
            else stored.receive_processing_emails
        ),
        shown={
            name: _text(form, _shown(name)) or ""
            for name in (*names, FIELD_RECEIVE_PROCESSING_EMAILS)
        },
    )


def profile_refusal(status_code: int, text: str | None) -> Refusal:
    """The page message for a refused profile save."""
    if status_code == 422:
        message = page_text(
            "The server did not accept one of the values. An ORCID iD is four groups of"
            " four characters joined by hyphens, digits except that the last may be an X,"
            " such as 0000-0002-1825-0097."
        )
    elif status_code == 409:
        message = page_text("Your profile changed while this form was open. Try again.")
    elif status_code == 404:
        message = page_text("Your profile could not be found.")
    else:
        message = page_text(
            "The server answered with status %(status)s and did not save your profile.",
            status=status_code,
        )
    return Refusal(message=message, server_text=text)


def _profile_notice(notice: ProfileNotice | None) -> Markup | None:
    match notice:
        case None:
            return None
        case ProfileNotice.SAVED:
            return page_text("Profile saved.")
        case ProfileNotice.UNCHANGED:
            return page_text("Nothing in your profile changed, so nothing was saved.")
    assert_never(notice)


async def _save(request: Request, response: Response, form: FormData) -> Response:
    """Keep the form's choices: in the profile for a signed-in user, else in the
    preferences cookie. Answers `response`, or the Settings page with the API's
    reason when the profile write fails, or, saving nothing, when the user's
    profile could not be read. After a 409 whose re-read failed it writes only the
    fields the form sent (below).

    A signed-in user whose stamp is null (`session.merge_preferences_once`) gets the
    once-only fill first; a failed fill is logged there and the save goes ahead.

    When the fill succeeded or answered 409 (`PageViewer.profile_only`), the save
    writes only the fields the form sent. A 409 means another request set the stamp
    after this one read the profile, so the values this request read may be stale;
    the save writes none of them, whether or not the profile could be read again.

    When the fill failed without a 409, the stamp is taken as unset, and the save
    writes every UI setting: the fields the form sent, and the others with the
    values the page renders with (`_form_preferences`), which include the cookie's.
    The save's write sets the stamp (`routes.user.patch_me`), which ends the fill,
    so this write is the one that copies the cookie's settings into the profile.

    The fill runs before the save, instead of the save writing the cookie's values
    itself, so that a profile another request stamped is not overwritten with
    values read before that write."""
    viewer = cached_viewer(request)
    if viewer.signed_in:
        if viewer.profile is None:
            return await _render(request, viewer, status_code=503)
        viewer = await merge_preferences_once(request, viewer)
        shown = None if viewer.profile_only else _form_preferences(request, viewer)
        answer = await call_api(
            request,
            "PATCH",
            URL_USER_ME,
            token=viewer.api_token,
            json=_profile_update(form, shown),
        )
        if not answer.ok:
            # The route set the page language from the viewer before the fill; the
            # fill can change which settings apply (`PageViewer.profile_only`).
            with page_language(resolve_page_language(request, viewer)):
                return await _render(
                    request, viewer, message=answer.error_message(), status_code=answer.status_code
                )
        return response
    set_preferences_cookie(response, _submitted_preferences(form, read_preferences(request)))
    return response


def _form_preferences(request: Request, viewer: PageViewer) -> Preferences:
    """The choices the form preselects, which are the settings the page renders with
    (`rendering.page_preferences`), with an unset language as "Match my browser".
    The form posts every setting, so a save that changes one keeps the cookie's
    others instead of writing '' over them."""
    return page_preferences(read_preferences(request), viewer)


async def _render(
    request: Request,
    viewer: PageViewer,
    *,
    message: Markup | None = None,
    status_code: int = 200,
    profile_refusal: Refusal | None = None,
    profile_form: ProfileForm | None = None,
) -> HTMLResponse:
    """The Settings page. For a signed-in user whose profile could not be read, the
    page says so instead of showing the form. After a fill whose 409 was followed by
    a failed re-read (`PageViewer.stamped_unread`) it shows no form either, because
    the form would preselect, and post, values from the profile read before the 409,
    which the request that set the stamp may have changed. Its notice says only that
    the settings cannot be shown, because a later save is a new request, and whether
    it goes through depends on that request's own profile read. A failed save's
    reason (`status_code` 400 or above) is shown before either notice."""
    shown = _form_preferences(request, viewer)
    profile_unread = viewer.signed_in and (viewer.profile is None or viewer.stamped_unread)
    if profile_unread:
        if viewer.profile is None:
            unread = page_text(
                "Your profile could not be read, so your settings cannot be shown or saved"
                " right now. Try again in a moment."
            )
        else:
            unread = page_text("Your settings cannot be shown right now. Try again in a moment.")
        failure = message if message is not None and status_code >= 400 else None
        message = unread if failure is None else Markup("{} {}").format(failure, unread)
    return await render_page(
        request,
        "settings.html",
        {
            "nav_current": PAGE_SETTINGS,
            "live_message": message,
            "profile_unread": profile_unread,
            "field_color_scheme": FIELD_COLOR_SCHEME,
            "field_density": FIELD_DENSITY,
            "field_show_cli_commands": FIELD_SHOW_CLI_COMMANDS,
            "languages": [
                (UiLanguage.UNSET, page_text("Match my browser"), None),
                *(
                    (option, language_name(option), language_flag(option))
                    for option in INTERFACE_LANGUAGES
                ),
            ],
            "selected_language": shown.language,
            # Each choice with the `<html>` attribute and color-scheme meta the page
            # takes from it, which the page shows as it is picked
            # (`static/pages/settings_preview.js`).
            "color_schemes": [
                (
                    option,
                    color_scheme_label(option),
                    scheme_attribute(option),
                    color_scheme_meta(option),
                )
                for option in UiColorScheme
            ],
            "selected_color_scheme": shown.color_scheme,
            "densities": [
                (option, density_label(option), density_attribute(option)) for option in UiDensity
            ],
            "selected_density": shown.density,
            "show_cli_commands": bool(
                viewer.profile is not None and viewer.profile.get("ui_show_cli_commands")
            ),
            "profile_form": (
                profile_form
                if profile_form is not None
                else _stored_profile_form(viewer.profile)
                if viewer.signed_in and viewer.profile is not None and not profile_unread
                else None
            ),
            "profile_refusal": profile_refusal,
            "profile_path": PAGE_SETTINGS_PROFILE,
            # (name, label, rows, autocomplete), from `PROFILE_TEXT_FIELD_FORMS`.
            "profile_text_fields": [
                (name, page_text(label), rows, autocomplete)
                for name in PROFILE_TEXT_FIELDS
                for label, rows, autocomplete in [PROFILE_TEXT_FIELD_FORMS[name]]
            ],
            "field_orcid": FIELD_ORCID,
            "field_receive_processing_emails": FIELD_RECEIVE_PROCESSING_EMAILS,
            "shown_prefix": SHOWN_FIELD_PREFIX,
        },
        status_code=status_code,
    )


async def render_form_again(request: Request) -> HTMLResponse | None:
    """The Settings form again, status 403, for an anonymous post that the CSRF
    check refused although the browser's preferences cookie has a value (`pages.csrf`):
    for example, two pages loaded before the browser had the cookie each minted a
    value and the cookie kept the other page's, or the form is from a session's page
    and the browser no longer sends that session's cookie (`session.session_ended`).
    Nothing is saved; the form carries the cookie's value, so submitting it again
    succeeds. None for a session's post, whose value is the session's (the 403 page),
    a post with the cookie of a session that has ended since (`session.session_ended`;
    the page that moves on to sign in, `csrf._sign_in_again`), or a browser without
    the cookie's value (the 403 page)."""
    if (
        cached_viewer(request).session is not None
        or await session_ended(request)
        or read_preferences(request).csrf_value is None
    ):
        return None
    set_form_page(request, PAGE_SETTINGS)
    with page_language(resolve_page_language(request)):
        return await _render(
            request,
            ANONYMOUS_VIEWER,
            message=page_text(
                "Nothing was saved, because the form was out of date. Choose your settings"
                " again and save."
            ),
            status_code=403,
        )


@router.get(PAGE_SETTINGS, response_class=HTMLResponse)
async def settings_page(
    request: Request,
    saved: bool = Query(False, alias=SAVED_QUERY),
    profile: ProfileNotice | None = Query(None, alias=PROFILE_QUERY),
) -> HTMLResponse:
    return await _render(
        request,
        cached_viewer(request),
        message=page_text("Settings saved.") if saved else _profile_notice(profile),
    )


@router.post(PAGE_SETTINGS)
@refused_form_answer(render_form_again)
async def save_settings(request: Request) -> Response:
    set_form_page(request, PAGE_SETTINGS)
    form = await read_page_form(request, max_fields=_MAX_FORM_FIELDS)
    location = SAVED_LOCATION
    if FIELD_RETURN_TO in form:
        location = safe_return_path(form.get(FIELD_RETURN_TO)) or SAVED_LOCATION
    return await _save(request, RedirectResponse(location, status_code=303), form)


@profile_router.post(PAGE_SETTINGS_PROFILE)
async def save_profile(request: Request) -> Response:
    """Save the profile form through `PATCH /user/me`, only the fields it changed
    (`profile_update`), and go back to Settings. Saves nothing while the profile could
    not be read, as the Settings form does. A refused save shows the Settings page
    with the server's reason and the values sent."""
    set_form_page(request, PAGE_SETTINGS)
    form = await read_page_form(request, max_fields=_MAX_PROFILE_FIELDS)
    viewer = cached_viewer(request)
    if viewer.profile is None:
        return await _render(request, viewer, status_code=503)
    update = profile_update(form)
    if not update:
        return RedirectResponse(
            f"{PAGE_SETTINGS}?{PROFILE_QUERY}={ProfileNotice.UNCHANGED.value}", status_code=303
        )
    answer = await call_api(request, "PATCH", URL_USER_ME, token=viewer.api_token, json=update)
    if not answer.ok:
        return await _render(
            request,
            viewer,
            status_code=answer.status_code,
            profile_refusal=profile_refusal(answer.status_code, server_text(answer)),
            profile_form=_submitted_profile_form(form, _stored_profile_form(viewer.profile)),
        )
    return RedirectResponse(
        f"{PAGE_SETTINGS}?{PROFILE_QUERY}={ProfileNotice.SAVED.value}", status_code=303
    )
