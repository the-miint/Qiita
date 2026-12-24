"""`python -m qiita_control_plane.terms [PATH]`: check a terms file the way the
control plane loads it at startup. Without PATH, checks the packaged file.

Prints the version and exits 0, or prints the cause and the path and exits 1. Run
by `make preflight` (against the checkout's file) and `make verify-deploy` (against
the deployed package, as the service account)."""

import logging
import sys
from pathlib import Path

from . import TermsUnavailable, load_terms, packaged_terms_file


def main(argv: list[str]) -> int:
    if len(argv) > 1:
        print("usage: python -m qiita_control_plane.terms [PATH]", file=sys.stderr)
        return 2
    # The outcome is printed below; the loader's own log line would repeat it.
    logging.getLogger(load_terms.__module__).addHandler(logging.NullHandler())
    source = Path(argv[0]) if argv else packaged_terms_file()
    result = load_terms(source)
    if isinstance(result, TermsUnavailable):
        print(f"terms unavailable ({result.cause}) at {result.path}: {result.detail}")
        return 1
    print(f"terms version {result.version} at {result.path}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
