"""qiita user CLI — terms subcommands: show the terms of use, and accept them.

`terms show` prints the terms' link and version, their full text, ENA's
access-and-benefit-sharing statement and the notice for data users, without a token.
`terms accept` prints the link and the statement, then records that the caller
accepted that version; running it is the acceptance, as answering yes to the prompt
after `qiita login` is.
"""

import argparse
import sys

from .. import _common, _terms


def _handle_terms_show(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    terms = _common.report_call_errors(lambda: _terms.fetch_terms(args.base_url))
    if terms is _common.CALL_FAILED:
        return 1
    print(_terms.full_terms_text(terms), end="")
    return 0


def _handle_terms_accept(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return _terms.accept_current_terms(args.base_url, token)
