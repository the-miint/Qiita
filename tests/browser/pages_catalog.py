"""Every page the browser tier visits, and who it visits each as.

A view is anonymous, a `DEMO_ROLES` name, or "no_terms" (signed in, terms not yet
accepted). `PAGES` lists each page with its path (from the seed) and its views; a
page is visited as each of its views, in each language. The first view listed is the
one whose Tab order and accessibility tree are stored.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_ADMIN_TRANSLATION,
    PAGE_HOME,
    PAGE_REFERENCE,
    PAGE_SETTINGS,
    PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
    PAGE_STUDY,
    PAGE_STUDY_LIST,
    PAGE_TERMS,
    PAGE_TERMS_ACCEPT,
    PAGE_TICKET,
    PAGE_TICKET_LIST,
    PAGE_TICKET_RERUN,
    PAGE_WORKFLOW,
)
from qiita_control_plane.testing.demo_seed import DemoSeed

ANONYMOUS = "anonymous"
SIGNED_IN = ("user", "wet_lab_admin", "admin")
EVERYONE = ("user", ANONYMOUS, "wet_lab_admin", "admin", "no_terms")
LANGUAGES = ("en-US", "es-MX")
LONG_PAGE_TAB_STOPS = 150


@dataclass(frozen=True)
class PageCase:
    name: str
    path: Callable[[DemoSeed], str]
    views: tuple[str, ...]
    # A page whose first view lists thousands of rows (the signed-in study list
    # shows every study the reader may read): its Tab walk covers the first
    # `LONG_PAGE_TAB_STOPS` stops and then the way out after the last one.
    long: bool = False


def _fixed(path: str) -> Callable[[DemoSeed], str]:
    return lambda seed: path


def _ticket(case: str) -> Callable[[DemoSeed], str]:
    return lambda seed: PAGE_TICKET.format(n=seed.tickets[case])


PAGES: list[PageCase] = [
    PageCase("home", _fixed(PAGE_HOME), EVERYONE),
    PageCase("study-list", _fixed(PAGE_STUDY_LIST), EVERYONE, long=True),
    PageCase(
        "study-list-search", _fixed(PAGE_STUDY_LIST + "?q=soil"), ("user", ANONYMOUS), long=True
    ),
    PageCase(
        "study-public", lambda seed: PAGE_STUDY.format(handle=seed.public_study.handle), EVERYONE
    ),
    PageCase(
        "study-own", lambda seed: PAGE_STUDY.format(handle=seed.own_study.handle), ("user", "admin")
    ),
    PageCase(
        "study-shared", lambda seed: PAGE_STUDY.format(handle=seed.shared_study.handle), ("user",)
    ),
    PageCase("ticket-list", _fixed(PAGE_TICKET_LIST), SIGNED_IN),
    PageCase("workflow", _fixed(PAGE_WORKFLOW), SIGNED_IN),
    PageCase("reference", _fixed(PAGE_REFERENCE), EVERYONE),
    PageCase("settings", _fixed(PAGE_SETTINGS), EVERYONE),
    PageCase("sign-out-all", _fixed(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS), ("user",)),
    PageCase("about", _fixed(PAGE_ABOUT), EVERYONE),
    PageCase("terms", _fixed(PAGE_TERMS), EVERYONE),
    PageCase("terms-accept", _fixed(PAGE_TERMS_ACCEPT), ("no_terms",)),
    PageCase("admin-translation", _fixed(PAGE_ADMIN_TRANSLATION), ("admin",)),
    PageCase("not-found", _fixed("/no-such-page"), ("user", ANONYMOUS)),
    PageCase(
        "ticket-rerun",
        lambda seed: PAGE_TICKET_RERUN.format(n=seed.tickets["failed_retriable"]),
        ("user",),
    ),
    *(
        PageCase(f"ticket-{case.replace('_', '-')}", _ticket(case), ("user",))
        for case in (
            "pending_held",
            "queued",
            "processing",
            "completed",
            "completed_follow_on_error",
            "failed_retriable",
            "failed_permanent",
            "no_data",
            "cancelled",
        )
    ),
]

# Every (page, view) the tier visits, each in both languages.
PAGE_VIEWS: list[tuple[PageCase, str]] = [(case, view) for case in PAGES for view in case.views]
