"""Compile the pages' gettext catalogs: `python -m qiita_control_plane.pages.compile_catalogs`.

The Makefile's `build-control-plane` and `deploy/activate.sh` run it. It runs
`pybabel compile` over `locale/` and then decides the exit status itself, because
`pybabel compile`'s own does not match what the pages need (Babel 2.19.0):

- A translation that names a placeholder its message lacks makes `pybabel compile`
  exit 1, though it writes the `.mo`. The page renders that one string in en-US
  (`i18n.TRANSLATION_FORMAT_ERRORS`), so it is reported here and the exit status
  stays 0. `pybabel compile` lets other mismatches through with exit 0 (a dropped
  placeholder, most stray `%` signs); the missing-translations report
  (`translation_catalog`) lists every one.
- A catalog whose header is marked fuzzy is skipped with exit status 0 and no
  `.mo`. Without a `.mo`, every page in that language fails
  (`i18n.load_translations`), so a catalog left without one exits 1.

Each `.mo` is removed before the compile, so one left by an earlier build cannot
stand in for one this compile skipped.
"""

import sys
from pathlib import Path

from babel.messages.frontend import CommandLineInterface

from ..languages import CATALOG_DOMAIN, LOCALE_DIR


def compile_catalogs(locale_dir: Path = LOCALE_DIR) -> int:
    """Compile every catalog under `locale_dir`; the exit status (0 or 1)."""
    sources = sorted(locale_dir.glob(f"*/LC_MESSAGES/{CATALOG_DOMAIN}.po"))
    if not sources:
        print(f"compile_catalogs: no {CATALOG_DOMAIN}.po under {locale_dir}", file=sys.stderr)
        return 1
    for source in sources:
        source.with_suffix(".mo").unlink(missing_ok=True)
    errors = CommandLineInterface().run(
        ["pybabel", "compile", "-d", str(locale_dir), "-D", CATALOG_DOMAIN]
    )
    if errors:
        print(
            "compile_catalogs: pybabel compile reported translation errors (above); each"
            " such string renders in en-US. Not failing the build for them;"
            " `qiita-admin translation list` lists every placeholder mismatch.",
            file=sys.stderr,
        )
    missing = [source for source in sources if not source.with_suffix(".mo").is_file()]
    for source in missing:
        print(
            f"compile_catalogs: {source} was not compiled (a header marked fuzzy is"
            " skipped); pages in its language would fail",
            file=sys.stderr,
        )
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(compile_catalogs())
