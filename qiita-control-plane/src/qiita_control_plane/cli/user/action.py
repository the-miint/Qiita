"""qiita user CLI — `action list`, a thin client over GET /action."""

import argparse

from qiita_common.api_paths import PATH_ACTION_PREFIX, PATH_ACTION_ROOT

from .. import _common


def _list_actions(base_url: str, token: str) -> dict:
    """GET /api/v1/action. Returns the enabled action versions that the caller may
    submit a work ticket for."""
    return _common.call("GET", base_url, token, PATH_ACTION_PREFIX + PATH_ACTION_ROOT)


def _handle_action_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Print the actions that you may submit with `qiita ticket submit`: each one's
    action_id, action_version, target kind, description and audience."""
    return _common.run_http_subcommand(lambda t: _list_actions(args.base_url, t))
