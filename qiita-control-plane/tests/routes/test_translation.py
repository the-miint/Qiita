"""GET /admin/translation: the missing-translations report, for wet_lab_admin+ with
`admin:translation_read`. What the report holds is tested against fixture catalogs in
tests/test_translation_catalog.py; here the app serves a report built from one."""

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_ADMIN_TRANSLATION
from qiita_common.auth_constants import Scope, SystemRole, TokenOrigin
from qiita_common.models import TranslationReportResponse, UiLanguage

from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.main import app
from qiita_control_plane.translation_catalog import (
    TranslationReportUnavailable,
    catalog_path,
    load_app_translation_report,
    load_translation_report,
    translation_report,
)

pytestmark = pytest.mark.db

_HEADER = 'msgid ""\nmsgstr ""\n"Language: {locale}\\n"\n\n'


@pytest.fixture
def served_report(tmp_path):
    """The app serves a report built from two one-message catalogs, the es-MX one
    without a translation; restored afterwards."""
    for language, body in (
        (UiLanguage.EN_US, 'msgid "Studies"\nmsgstr ""\n'),
        (UiLanguage.ES_MX, 'msgid "Studies"\nmsgstr ""\n'),
    ):
        path = catalog_path(tmp_path, language)
        path.parent.mkdir(parents=True)
        path.write_text(_HEADER.format(locale=language.value.replace("-", "_")) + body)
    load_app_translation_report(app)
    prior = app.state.translation_report
    app.state.translation_report = translation_report(tmp_path)
    yield app.state.translation_report
    app.state.translation_report = prior


@pytest_asyncio.fixture
async def wet_without_scope(role_keyed_clients):
    """A wet_lab_admin token minted without admin:translation_read."""
    pool = role_keyed_clients["pool"]
    scopes = ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN] - {Scope.ADMIN_TRANSLATION_READ}
    token, _ = await mint_api_token(
        pool,
        principal_idx=role_keyed_clients["wet_session"]["principal_idx"],
        label="translation-no-scope",
        scopes=sorted(scopes),
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        yield client


@pytest.mark.parametrize("role", ["wet", "admin"])
async def test_wet_lab_admin_and_system_admin_read_it(role_keyed_clients, served_report, role):
    resp = await role_keyed_clients[role].get(URL_ADMIN_TRANSLATION)
    assert resp.status_code == 200, resp.text
    body = TranslationReportResponse.model_validate(resp.json())
    assert body == served_report
    assert [m.msgid for m in body.languages[0].missing] == ["Studies"]


async def test_a_user_is_refused(role_keyed_clients, served_report):
    resp = await role_keyed_clients["user"].get(URL_ADMIN_TRANSLATION)
    assert resp.status_code == 403, resp.text


async def test_anonymous_is_refused(role_keyed_clients, served_report):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_ADMIN_TRANSLATION)
    assert resp.status_code == 401, resp.text


async def test_a_token_without_the_scope_is_refused(wet_without_scope, served_report):
    resp = await wet_without_scope.get(URL_ADMIN_TRANSLATION)
    assert resp.status_code == 403, resp.text
    assert Scope.ADMIN_TRANSLATION_READ.value in resp.json()["detail"]


async def test_unreadable_catalogs_answer_503_naming_the_cause(role_keyed_clients):
    load_app_translation_report(app)
    prior = app.state.translation_report
    app.state.translation_report = TranslationReportUnavailable("/x/messages.po: missing")
    try:
        resp = await role_keyed_clients["wet"].get(URL_ADMIN_TRANSLATION)
    finally:
        app.state.translation_report = prior
    assert resp.status_code == 503, resp.text
    assert "/x/messages.po: missing" in resp.json()["detail"]


@pytest.mark.parametrize(
    "es_mx",
    [
        'msgid "Studies"\n<<<<<<< HEAD\nmsgstr "Estudios"\n=======\nmsgstr ""\n>>>>>>> other\n',
        "this is not a po file at all\n",
    ],
    ids=["conflict-markers", "not-a-po-file"],
)
async def test_a_malformed_catalog_answers_503_naming_it(role_keyed_clients, tmp_path, es_mx):
    for language, body in (
        (UiLanguage.EN_US, _HEADER.format(locale="en_US") + 'msgid "Studies"\nmsgstr ""\n'),
        (UiLanguage.ES_MX, es_mx),
    ):
        path = catalog_path(tmp_path, language)
        path.parent.mkdir(parents=True)
        path.write_text(body)
    load_app_translation_report(app)
    prior = app.state.translation_report
    app.state.translation_report = load_translation_report(tmp_path)
    try:
        resp = await role_keyed_clients["wet"].get(URL_ADMIN_TRANSLATION)
    finally:
        app.state.translation_report = prior
    assert resp.status_code == 503, resp.text
    assert str(catalog_path(tmp_path, UiLanguage.ES_MX)) in resp.json()["detail"]
