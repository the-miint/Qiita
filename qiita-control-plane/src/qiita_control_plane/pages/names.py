"""Names the pages share with browsers: the preferences cookie and the form fields.
The session cookie and the CSRF and refresh headers are named in
`auth.browser_session`."""

# Holds an anonymous visitor's language, color scheme and density, and the random
# value the Settings form echoes back (`pages.preferences`).
PREFERENCES_COOKIE_NAME = "__Host-qiita_prefs"

# The hidden field every page form carries its CSRF value in.
CSRF_FORM_FIELD = "csrf_token"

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
