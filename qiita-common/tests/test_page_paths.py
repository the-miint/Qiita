"""Parity checks for `qiita_common.page_paths`.

The REST parity test (`test_api_paths.py`) composes `URL_*` from `API_PREFIX`, a
router prefix and a `PATH_*`; page paths live outside `API_PREFIX` and are written
whole, so they get these checks instead.
"""

import re
import string

from qiita_common import page_paths
from qiita_common.auth_constants import API_PREFIX

_SEGMENT_RE = re.compile(r"^(?:[a-z]+(?:-[a-z]+)*|\{[a-z_]+\})$")


def _declared() -> dict[str, str]:
    return {name: getattr(page_paths, name) for name in dir(page_paths) if name.startswith("PAGE_")}


def test_every_page_constant_is_listed_once():
    declared = _declared()
    del declared["PAGE_PATHS"]
    listed = list(page_paths.PAGE_PATHS)
    assert len(listed) == len(set(listed)), "PAGE_PATHS lists a path twice"
    missing = sorted(name for name, value in declared.items() if value not in listed)
    assert not missing, f"PAGE_* constants missing from PAGE_PATHS: {missing}"
    assert len(set(declared.values())) == len(declared), "two PAGE_* constants share a path"
    assert set(declared.values()) == set(listed)


def test_page_paths_are_top_level_and_outside_the_api():
    for path in page_paths.PAGE_PATHS:
        assert path.startswith("/"), path
        assert not path.startswith(f"{API_PREFIX}/") and path != API_PREFIX, path
        if path == page_paths.PAGE_HOME:
            continue
        assert not path.endswith("/"), f"{path} ends with a slash"
        for segment in path.split("/")[1:]:
            assert _SEGMENT_RE.match(segment), f"{path}: segment {segment!r}"
        assert not path.split("/")[1].startswith("{"), f"{path} starts with a placeholder"


def test_placeholders_fill_with_format():
    for path in page_paths.PAGE_PATHS:
        names = [field for _, field, _, _ in string.Formatter().parse(path) if field]
        filled = path.format(**{name: "X1" for name in names})
        assert "{" not in filled and "}" not in filled, path


def test_every_page_path_starts_with_a_reserved_folder_name():
    for path in page_paths.PAGE_PATHS:
        if path == page_paths.PAGE_HOME:
            continue
        assert path.split("/")[1] in page_paths.RESERVED_PORTAL_FOLDER_NAMES, path


def test_reserved_names_include_the_api_prefix():
    assert API_PREFIX.split("/")[1] in page_paths.RESERVED_PORTAL_FOLDER_NAMES
