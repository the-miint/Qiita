-- migrate:up

-- The web interface's Settings, stored in the user's profile and set through
-- PATCH /user/me (`qiita profile set`). The three text columns follow the
-- other free-form profile columns' NOT NULL DEFAULT '' shape; '' means not
-- set. Each CHECK lists the allowed values plus '', and is mirrored by a
-- StrEnum in qiita_common.models.user (UiLanguage, UiColorScheme, UiDensity).

-- The ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on qiita.user, and
-- the running API's queries on the table queue behind that wait. SET LOCAL
-- bounds it for this file's transaction; when it runs out, rerun
-- `make migrate`. The value and the reason for it are those of the migration
-- that adds api_token.origin.
SET LOCAL lock_timeout = '3s';

ALTER TABLE qiita.user
    ADD COLUMN ui_language TEXT NOT NULL DEFAULT ''
        CONSTRAINT user_ui_language_check
        CHECK (ui_language IN ('', 'en-US', 'es-MX')),
    ADD COLUMN ui_color_scheme TEXT NOT NULL DEFAULT ''
        CONSTRAINT user_ui_color_scheme_check
        CHECK (ui_color_scheme IN ('', 'light', 'dark', 'high_contrast', 'classic')),
    ADD COLUMN ui_density TEXT NOT NULL DEFAULT ''
        CONSTRAINT user_ui_density_check
        CHECK (ui_density IN ('', 'comfortable', 'compact')),
    ADD COLUMN ui_show_cli_commands BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN qiita.user.ui_language IS
    'Interface language from the web interface''s Settings; '''' means not set.';
COMMENT ON COLUMN qiita.user.ui_color_scheme IS
    'Color scheme from the web interface''s Settings; '''' means not set.';
COMMENT ON COLUMN qiita.user.ui_density IS
    'Layout density from the web interface''s Settings; '''' means not set.';
COMMENT ON COLUMN qiita.user.ui_show_cli_commands IS
    'Whether the web interface shows the CLI command under each view, from its Settings.';


-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

ALTER TABLE qiita.user
    DROP COLUMN IF EXISTS ui_show_cli_commands,
    DROP COLUMN IF EXISTS ui_density,
    DROP COLUMN IF EXISTS ui_color_scheme,
    DROP COLUMN IF EXISTS ui_language;
