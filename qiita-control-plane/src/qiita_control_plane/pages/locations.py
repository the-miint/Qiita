"""Where pages send a browser to sign in and to accept the terms, each carrying the
page to come back to."""

from urllib.parse import quote

from qiita_common.api_paths import URL_AUTH_LOGIN
from qiita_common.page_paths import PAGE_TERMS_ACCEPT

from ..auth.handoff import LOGIN_RETURN_TO_KEY

# The query parameter of `/terms/accept` that carries the page to go on to.
TERMS_NEXT_QUERY = "next"


def sign_in_location(return_path: str | None) -> str:
    """`/auth/login`, carrying the page to return to after sign-in."""
    if return_path is None:
        return URL_AUTH_LOGIN
    return f"{URL_AUTH_LOGIN}?{LOGIN_RETURN_TO_KEY}={quote(return_path, safe='/')}"


def terms_prompt_location(return_path: str | None) -> str:
    """The terms prompt, carrying the page to go on to after accepting."""
    if return_path is None:
        return PAGE_TERMS_ACCEPT
    return f"{PAGE_TERMS_ACCEPT}?{TERMS_NEXT_QUERY}={quote(return_path, safe='/')}"
