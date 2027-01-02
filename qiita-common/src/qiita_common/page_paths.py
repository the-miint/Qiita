"""The web pages' paths: the top-level, singular paths the control plane serves
HTML at, outside `API_PREFIX` (the REST routes are in `api_paths`).

Each `PAGE_*` constant is the full path, used as written by the page route's
decorator and by every link to the page. A path with a `{placeholder}` segment is
filled with `str.format`. `PAGE_PATHS` lists every constant; a parity test fails
on a constant missing from it.

`RESERVED_PORTAL_FOLDER_NAMES` lists the first segment of every page path and of
every path the control plane serves outside the pages: names a portal served from
a folder on the same host (`/emp/study/QS41`) may not take.
"""

from qiita_common.auth_constants import API_PREFIX

PAGE_HOME = "/"
PAGE_STUDY_LIST = "/study"
PAGE_STUDY = "/study/{handle}"
PAGE_STUDY_ACCESS = "/study/{handle}/access"
PAGE_STUDY_TRADITIONAL_KNOWLEDGE = "/study/{handle}/traditional-knowledge"
PAGE_TICKET_LIST = "/ticket"
PAGE_TICKET = "/ticket/{n}"
PAGE_TICKET_STATUS = "/ticket/{n}/status"
PAGE_TICKET_RERUN = "/ticket/{n}/rerun"
PAGE_TICKET_DISMISS = "/ticket/{n}/dismiss"
PAGE_WORKFLOW = "/workflow"
PAGE_REFERENCE = "/reference"
PAGE_SETTINGS = "/settings"
PAGE_SETTINGS_PROFILE = "/settings/profile"
PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS = "/settings/sign-out-all-browsers"
PAGE_STAY_SIGNED_IN = "/stay-signed-in"
PAGE_ABOUT = "/about"
PAGE_TERMS = "/terms"
PAGE_TERMS_ACCEPT = "/terms/accept"
PAGE_LOGOUT = "/logout"
PAGE_ADMIN_TRANSLATION = "/admin/translation"

PAGE_PATHS: tuple[str, ...] = (
    PAGE_HOME,
    PAGE_STUDY_LIST,
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_STUDY_TRADITIONAL_KNOWLEDGE,
    PAGE_TICKET_LIST,
    PAGE_TICKET,
    PAGE_TICKET_STATUS,
    PAGE_TICKET_RERUN,
    PAGE_TICKET_DISMISS,
    PAGE_WORKFLOW,
    PAGE_REFERENCE,
    PAGE_SETTINGS,
    PAGE_SETTINGS_PROFILE,
    PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
    PAGE_STAY_SIGNED_IN,
    PAGE_ABOUT,
    PAGE_TERMS,
    PAGE_TERMS_ACCEPT,
    PAGE_LOGOUT,
    PAGE_ADMIN_TRANSLATION,
)

# The first segment of the REST API's paths ("api" of "/api/v1"). The control plane
# answers every path under it as the API, never as a page, whatever version
# follows.
API_FIRST_SEGMENT = API_PREFIX.split("/")[1]

# The first segment of every page path, and of the paths the control plane serves
# outside the pages: the REST API (`API_PREFIX`), the API documentation, the static
# files and the health probes (`qiita_control_plane.root_paths`). A control-plane
# test checks that every path the app serves starts with one of these.
RESERVED_PORTAL_FOLDER_NAMES: frozenset[str] = frozenset(
    {path.split("/")[1] for path in PAGE_PATHS if path != PAGE_HOME}
    | {API_FIRST_SEGMENT, "docs", "redoc", "openapi.json", "static", "health", "healthz"}
)
