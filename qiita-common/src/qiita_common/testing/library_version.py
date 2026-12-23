"""A stand-in for `linked_library_version` / `staged_library_version`."""

from __future__ import annotations

from collections.abc import Callable


def library_version_stub(library: str, version: str | Callable[[], str]) -> Callable[..., str]:
    """Answer `version` (or what it returns, when it is a callable read at each call) for
    `library`, whose name is the call's last argument, and fail the test when asked for
    any other library."""

    def stub(*args: object) -> str:
        assert args[-1] == library, f"asked for {args[-1]!r}, not {library!r}"
        return version() if callable(version) else version

    return stub
