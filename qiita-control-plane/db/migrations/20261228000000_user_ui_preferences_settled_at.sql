-- migrate:up

-- The ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on qiita.user, and
-- the running API's queries on the table queue behind that wait. SET LOCAL
-- bounds it for this file's transaction; when it runs out, rerun
-- `make migrate`. The value and the reason for it are those of the migration
-- that adds api_token.origin.
SET LOCAL lock_timeout = '3s';

-- When the Settings chosen before sign-in stopped being able to fill the profile:
-- when the once-only fill of the UI settings ran, or the user first set a UI
-- setting themselves; NULL until then. What the fill is and why it runs once:
-- `routes.user._fill_empty`; why the user's own write sets it:
-- `routes.user.patch_me`.
ALTER TABLE qiita.user
    ADD COLUMN ui_preferences_settled_at TIMESTAMPTZ;

COMMENT ON COLUMN qiita.user.ui_preferences_settled_at IS
    'When the Settings chosen before sign-in stopped being able to fill the'
    ' profile: when the once-only fill of the UI settings (PATCH /user/me with'
    ' fill_empty) ran, set even when it filled nothing, or when a PATCH /user/me without it'
    ' first wrote ui_language, ui_color_scheme or ui_density; NULL until then.'
    ' Once set, no fill runs.';

-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

ALTER TABLE qiita.user
    DROP COLUMN IF EXISTS ui_preferences_settled_at;
