-- migrate:up

-- The ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on qiita.user, and
-- the running API's queries on the table queue behind that wait. SET LOCAL
-- bounds it for this file's transaction; when it runs out, rerun
-- `make migrate`. The value and the reason for it are those of the migration
-- that adds api_token.origin.
SET LOCAL lock_timeout = '3s';

-- When the web interface copied the Settings a visitor chose before signing in
-- into the user's empty profile settings; NULL until then. The copy happens
-- once per user (`PATCH /user/me` with `fill_empty`), and this column is what
-- makes it once: the UPDATE that fills and stamps runs only while it is NULL.
-- Existing users start NULL, so each gets the copy at their next signed-in page.
ALTER TABLE qiita.user
    ADD COLUMN ui_preferences_merged_at TIMESTAMPTZ;

COMMENT ON COLUMN qiita.user.ui_preferences_merged_at IS
    'When the Settings chosen before sign-in filled the empty UI settings;'
    ' NULL until then. Set once, by PATCH /user/me with fill_empty.';

-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

ALTER TABLE qiita.user
    DROP COLUMN IF EXISTS ui_preferences_merged_at;
