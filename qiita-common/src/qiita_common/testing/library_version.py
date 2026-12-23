"""A stand-in for `linked_library_version` / `staged_library_version`."""

from __future__ import annotations

from collections.abc import Callable


def library_version_stub(library: str, version: str) -> Callable[..., str]:
    """Answer `version` for `library`, whose name is the call's last argument, and fail
    the test when asked for any other library."""

    def stub(*args: object) -> str:
        assert args[-1] == library, f"asked for {args[-1]!r}, not {library!r}"
        return version

    return stub
