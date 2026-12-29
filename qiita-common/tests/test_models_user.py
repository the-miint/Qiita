"""Tests for the user-management Pydantic models."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from qiita_common.models import UserUpdate

# Every UserUpdate field but orcid is backed by a NOT NULL column. Derived from
# the model, so a new field is checked here until it is classified.
_NOT_NULL_FIELDS = sorted(set(UserUpdate.model_fields) - {"orcid"})

# A row no PATCH has touched: the migration's column defaults.
_UNSET_PREFERENCES = {
    "ui_language": "",
    "ui_color_scheme": "",
    "ui_density": "",
    "ui_show_cli_commands": False,
    "ui_preferences_settled_at": None,
}


def test_user_create_minimal():
    from qiita_common.models import UserCreate

    u = UserCreate(display_name="Alice", email="alice@example.com")
    assert u.display_name == "Alice"
    assert u.email == "alice@example.com"
    assert u.affiliation == ""
    assert u.address == ""
    assert u.phone == ""
    assert u.orcid is None
    assert u.receive_processing_emails is True


def test_user_create_full_profile():
    from qiita_common.models import UserCreate

    u = UserCreate(
        display_name="Bob",
        email="bob@lab.org",
        affiliation="UCSD",
        address="9500 Gilman Dr, La Jolla, CA",
        phone="555-1234",
        orcid="0000-0002-1825-0097",
        receive_processing_emails=False,
    )
    assert u.affiliation == "UCSD"
    assert u.orcid == "0000-0002-1825-0097"
    assert u.receive_processing_emails is False


def test_user_create_rejects_empty_display_name():
    from qiita_common.models import UserCreate

    with pytest.raises(ValidationError):
        UserCreate(display_name="", email="a@b.com")


def test_user_create_rejects_invalid_email():
    from qiita_common.models import UserCreate

    with pytest.raises(ValidationError):
        UserCreate(display_name="Alice", email="not-an-email")


@pytest.mark.parametrize("orcid", ["bad", "0000-0002-1825-009", "abcd-efgh-ijkl-mnop"])
def test_user_create_rejects_invalid_orcid(orcid):
    from qiita_common.models import UserCreate

    with pytest.raises(ValidationError):
        UserCreate(display_name="Alice", email="a@b.com", orcid=orcid)


@pytest.mark.parametrize("orcid", ["0000-0002-1825-0097", "0000-0002-1694-233X"])
def test_user_create_accepts_valid_orcid(orcid):
    from qiita_common.models import UserCreate

    u = UserCreate(display_name="Alice", email="a@b.com", orcid=orcid)
    assert u.orcid == orcid


def test_user_update_all_optional():
    """PATCH /users/me should accept an empty body (no-op)."""
    u = UserUpdate()
    for field in UserUpdate.model_fields:
        assert getattr(u, field) is None, field
    assert u.model_dump(exclude_unset=True) == {}


def test_user_update_accepts_empty_string_to_clear_a_preference():
    from qiita_common.models import UiColorScheme, UiDensity, UiLanguage, UserUpdate

    u = UserUpdate(ui_language="", ui_color_scheme="", ui_density="")
    assert u.model_dump(exclude_unset=True) == {
        "ui_language": UiLanguage.UNSET,
        "ui_color_scheme": UiColorScheme.UNSET,
        "ui_density": UiDensity.UNSET,
    }


@pytest.mark.parametrize("field", _NOT_NULL_FIELDS)
def test_user_update_rejects_explicit_null(field):
    """The column is NOT NULL: null is refused, omission leaves the value
    unchanged."""
    with pytest.raises(ValidationError, match="must not be null") as excinfo:
        UserUpdate(**{field: None})
    assert [e["loc"] for e in excinfo.value.errors()] == [(field,)]


def test_user_update_accepts_null_orcid():
    """orcid is the one nullable column: null is sent, and clears it."""
    assert UserUpdate(orcid=None).model_dump(exclude_unset=True) == {"orcid": None}


@pytest.mark.parametrize(
    ("field", "value"),
    [("ui_language", "fr-FR"), ("ui_color_scheme", "sepia"), ("ui_density", "roomy")],
)
def test_user_update_rejects_unknown_preference_value(field, value):
    with pytest.raises(ValidationError):
        UserUpdate(**{field: value})


def test_user_response_accepts_fresh_user_row():
    """A fresh row holds '' in each text preference and false in the toggle;
    UserResponse.model_validate(dict(row)) in GET /user/me needs '' accepted."""
    from qiita_common.models import UiColorScheme, UiDensity, UiLanguage, UserResponse

    r = UserResponse.model_validate(
        {
            "principal_idx": 42,
            "display_name": "Fresh",
            "email": "fresh@example.com",
            "affiliation": "",
            "address": "",
            "phone": "",
            "orcid": None,
            "receive_processing_emails": True,
            "profile_complete": False,
            **_UNSET_PREFERENCES,
            "created_at": datetime(2026, 4, 26, tzinfo=UTC),
            "updated_at": datetime(2026, 4, 26, tzinfo=UTC),
        }
    )
    assert r.ui_language is UiLanguage.UNSET
    assert r.ui_color_scheme is UiColorScheme.UNSET
    assert r.ui_density is UiDensity.UNSET
    assert r.ui_show_cli_commands is False
    assert r.model_dump(mode="json")["ui_color_scheme"] == ""


def test_user_update_rejects_email_field():
    """email is intentionally absent from UserUpdate — extra='ignore' by
    default in Pydantic v2 means unknown fields are silently dropped, but
    the model's contract is clear from its definition: it has no email
    attribute. We verify by attribute access that the field truly doesn't
    exist (a regression that added it would surface here)."""
    from qiita_common.models import UserUpdate

    u = UserUpdate(affiliation="UCSD")
    assert not hasattr(u, "email")


def test_user_update_partial_orcid_validation():
    from qiita_common.models import UserUpdate

    with pytest.raises(ValidationError):
        UserUpdate(orcid="bad-format")


def test_user_response_round_trip():
    """A UserResponse must round-trip from a DB-row-shaped dict."""
    from qiita_common.models import UserResponse

    db_row = {
        "principal_idx": 42,
        "display_name": "Charlie",
        "email": "charlie@example.com",
        "affiliation": "UCSD",
        "address": "addr",
        "phone": "555-0000",
        "orcid": None,
        "receive_processing_emails": True,
        "profile_complete": True,
        "ui_language": "es-MX",
        "ui_color_scheme": "high_contrast",
        "ui_density": "compact",
        "ui_show_cli_commands": True,
        "ui_preferences_settled_at": datetime(2026, 4, 26, 10, 1, 0, tzinfo=UTC),
        "created_at": datetime(2026, 4, 26, 10, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 4, 26, 10, 5, 0, tzinfo=UTC),
    }
    r = UserResponse.model_validate(db_row)
    assert r.principal_idx == 42
    assert r.ui_color_scheme == "high_contrast"
    assert r.ui_show_cli_commands is True
    assert r.profile_complete is True
    assert r.created_at < r.updated_at


def test_user_response_rejects_zero_principal_idx():
    from qiita_common.models import UserResponse

    with pytest.raises(ValidationError):
        UserResponse(
            principal_idx=0,
            display_name="x",
            email="x@x.com",
            affiliation="",
            address="",
            phone="",
            orcid=None,
            receive_processing_emails=True,
            profile_complete=False,
            **_UNSET_PREFERENCES,
            created_at=datetime(2026, 4, 26, tzinfo=UTC),
            updated_at=datetime(2026, 4, 26, tzinfo=UTC),
        )


def test_user_response_profile_complete_reflects_input():
    """The model carries profile_complete as-given (the DB computes it via
    a GENERATED column; the model just relays)."""
    from qiita_common.models import UserResponse

    args = dict(
        principal_idx=1,
        display_name="x",
        email="x@x.com",
        orcid=None,
        receive_processing_emails=True,
        **_UNSET_PREFERENCES,
        created_at=datetime(2026, 4, 26, tzinfo=UTC),
        updated_at=datetime(2026, 4, 26, tzinfo=UTC),
    )
    r1 = UserResponse(
        **args,
        affiliation="A",
        address="B",
        phone="C",
        profile_complete=True,
    )
    assert r1.profile_complete is True

    r2 = UserResponse(
        **args,
        affiliation="",
        address="",
        phone="",
        profile_complete=False,
    )
    assert r2.profile_complete is False


@pytest.mark.parametrize("email", ["a+b@x.org", "pi@host.local"])
def test_lookup_email_accepts_addresses_emailstr_refuses(email):
    from pydantic import TypeAdapter

    from qiita_common.models._base import LookupEmail

    assert TypeAdapter(LookupEmail).validate_python(email) == email


@pytest.mark.parametrize("email", ["a\x00b@x.org", "a\tb@x.org", "a b@x.org", "no-at-sign"])
def test_lookup_email_rejects_malformed(email):
    from pydantic import TypeAdapter

    from qiita_common.models._base import LookupEmail

    with pytest.raises(ValidationError):
        TypeAdapter(LookupEmail).validate_python(email)


@pytest.mark.parametrize("field", sorted(["ui_language", "ui_color_scheme", "ui_density"]))
def test_fill_empty_comes_with_the_ui_fields(field):
    from qiita_common.models.user import UI_FILL_FIELDS

    assert field in UI_FILL_FIELDS
    u = UserUpdate(fill_empty=True, **{field: ""})
    assert u.model_dump(exclude_unset=True) == {"fill_empty": True, field: ""}


def test_fill_empty_alone_is_accepted():
    assert UserUpdate(fill_empty=True).model_dump(exclude_unset=True) == {"fill_empty": True}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("affiliation", "UCSD"),
        ("ui_show_cli_commands", True),
        ("orcid", None),
        ("receive_processing_emails", False),
    ],
)
def test_fill_empty_with_any_other_field_is_refused(field, value):
    with pytest.raises(ValidationError, match="fill_empty takes only"):
        UserUpdate(fill_empty=True, ui_language="es-MX", **{field: value})


def test_fill_empty_false_is_an_ordinary_update():
    u = UserUpdate(fill_empty=False, affiliation="UCSD")
    assert u.model_dump(exclude_unset=True) == {"fill_empty": False, "affiliation": "UCSD"}
