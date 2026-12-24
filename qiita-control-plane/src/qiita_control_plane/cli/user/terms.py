"""qiita user CLI — terms subcommands: show the terms of use, and accept them.

`terms show` prints the terms' link and version, ENA's access-and-benefit-sharing
statement and the notice for data users, without a token. `terms accept` prints the
link and the statement, then records that the caller accepted that version; running
it is the acceptance, as answering yes to the prompt after `qiita login` is.
"""

import argparse
import json
import sys

from .. import _common


def _handle_terms_show(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    try:
        terms = _common.fetch_terms(args.base_url)
    except _common.httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except _common.httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1
    print(json.dumps(terms.model_dump(), indent=2))
    return 0


def _handle_terms_accept(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    def _run(token: str) -> dict:
        terms = _common.fetch_terms(args.base_url)
        _common.print_terms(terms)
        accepted = _common.accept_terms(args.base_url, token, terms.version)
        print(f"Accepted the terms of use, version {accepted.version}.", file=sys.stderr)
        return accepted.model_dump(mode="json")

    return _common.run_http_subcommand(_run)
