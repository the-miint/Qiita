"""A status shown as icon, word and color: ticket states, step states and reference
statuses."""

from dataclasses import dataclass

from markupsafe import Markup


@dataclass(frozen=True)
class Badge:
    """A status shown as icon, word and color (WCAG 1.4.1): `css` names the color
    class, `icon` is hidden from screen readers, `label` is the word."""

    css: str
    icon: str
    label: Markup
