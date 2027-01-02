-- migrate:up

-- The ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on qiita.user, and
-- the running API's queries on the table queue behind that wait. SET LOCAL
-- bounds it for this file's transaction; when it runs out, rerun
-- `make migrate`. The value and the reason for it are those of the migration
-- that adds api_token.origin.
SET LOCAL lock_timeout = '3s';

-- What the column holds and when it is set: its COMMENT below. What the fill is
-- and why it runs once: `routes.user._fill_empty`; why the user's own write sets
-- it: `routes.user.patch_me`.
ALTER TABLE qiita.user
    ADD COLUMN ui_preferences_settled_at TIMESTAMPTZ;

-- The PATCH /user/me before this column wrote a UI setting without a stamp; the
-- users who set one then are stamped here, as the COMMENT below says, for the
-- reason `routes.user.patch_me` gives.
UPDATE qiita.user
   SET ui_preferences_settled_at = now()
 WHERE ui_language <> '' OR ui_color_scheme <> '' OR ui_density <> '';

COMMENT ON COLUMN qiita.user.ui_preferences_settled_at IS
    'When the Settings chosen before sign-in stopped being able to fill the'
    ' profile; NULL until then. Once set, no fill runs. It is set by the once-only'
    ' fill of the UI settings (PATCH /user/me with fill_empty), even when that'
    ' filled nothing; by a PATCH /user/me without fill_empty that writes'
    ' ui_language, ui_color_scheme or ui_density while it is NULL; and by the'
    ' migration that added the column, for every user whose profile then held one'
    ' of those three settings. That migration leaves it NULL for a user whose three'
    ' settings were all empty, including a user who had set one and cleared it back'
    ' to empty, since that cannot be told from never having set one. A control'
    ' plane from before this column writes those settings without setting it,'
    ' after that migration too (before the restart onto the new code, or after a'
    ' rollback): when it writes the settings of a user whose stamp is NULL, the'
    ' stamp stays NULL, so their empty settings can still be filled once.';

-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

ALTER TABLE qiita.user
    DROP COLUMN IF EXISTS ui_preferences_settled_at;
