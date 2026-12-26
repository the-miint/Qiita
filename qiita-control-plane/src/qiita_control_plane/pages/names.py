"""Names the pages share with browsers: cookies, headers and form fields."""

# Holds an anonymous visitor's language, color scheme and density, and the random
# value the Settings form echoes back (`pages.preferences`).
PREFERENCES_COOKIE_NAME = "__Host-qiita_prefs"

# Holds a signed-in browser's opaque session token.
SESSION_COOKIE_NAME = "__Host-qiita_session"

# The hidden field every page form carries its CSRF value in.
CSRF_FORM_FIELD = "csrf_token"

# The header a page script sends its CSRF value in on a request it makes itself.
CSRF_HEADER = "X-Qiita-CSRF"

# The header a page script sets on a background refresh, so the request is not
# counted as the user's activity.
REFRESH_HEADER = "X-Qiita-Refresh"

# The Settings form's fields (`pages.settings`), which the header's language
# switch posts too. A choice field the post leaves out keeps its stored value; one
# sent empty, or with a value outside the setting's allowed set, saves as unset.
FIELD_LANGUAGE = "language"
FIELD_COLOR_SCHEME = "color_scheme"
FIELD_DENSITY = "density"
# The signed-in Settings form's toggle for showing the matching `qiita` command.
FIELD_SHOW_CLI_COMMANDS = "show_cli_commands"
# The page the header's language switch returns to after the save.
FIELD_RETURN_TO = "return_to"
