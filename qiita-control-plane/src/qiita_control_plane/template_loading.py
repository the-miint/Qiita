"""The Jinja environments' file loading, shared by the pages (`pages.rendering`) and
the emails (`notify.render`).

Each environment is built with `auto_reload=False` and every template is loaded at
startup (`load_templates`), so a running process renders only the templates read
then. A deploy writes the new templates into the installed tree before the restart
(`deploy/activate.sh`); the process still running in that window keeps rendering the
templates its code was written for, and a template that does not parse fails the
boot rather than a later render.
"""

from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any

from jinja2 import Environment, FileSystemLoader


def build_template_environment(
    templates_dir: Path,
    *,
    autoescape: Callable[[str | None], bool],
    **options: Any,
) -> Environment:
    """A Jinja environment over `templates_dir` that reads each template from disk
    once. `options` are passed to `Environment` as they are."""
    return Environment(
        loader=FileSystemLoader(str(templates_dir)),
        auto_reload=False,
        autoescape=autoescape,
        trim_blocks=True,
        lstrip_blocks=True,
        **options,
    )


def is_template_name(name: str, extensions: Collection[str]) -> bool:
    """Whether a file under the templates directory is a template: its name ends in
    one of `extensions` (without the dot) and its last path segment does not start
    with a dot. An editor's swap file and a `.DS_Store` end otherwise; macOS writes
    a file's resource fork beside it on a non-HFS volume and into a tar archive as
    `._<name>`, which keeps the extension but is not text, and an editor's lock file
    is `.#<name>`."""
    last = name.rsplit("/", 1)[-1]
    return not last.startswith(".") and "." in last and last.rsplit(".", 1)[1] in extensions


def load_templates(environment: Environment, *, extensions: Collection[str]) -> list[str]:
    """Load and compile every template (`is_template_name`) and return their names.
    No other file in the directory is read. No template at all is an error."""
    names = environment.list_templates(filter_func=lambda name: is_template_name(name, extensions))
    if not names:
        raise RuntimeError(f"no templates ending in {sorted(extensions)} in {environment.loader!r}")
    for name in names:
        environment.get_template(name)
    return names
