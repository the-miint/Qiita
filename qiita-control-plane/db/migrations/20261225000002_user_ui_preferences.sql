-- migrate:up

-- A user's display preferences, read by the web UI and set through
-- PATCH /user/me (`qiita profile set`). The three text columns follow the
-- other free-form profile columns' NOT NULL DEFAULT '' shape; '' means the
-- user has not chosen one. Each CHECK lists the allowed values plus '', and
-- is mirrored by a StrEnum in qiita_common.models.user (UiLanguage,
-- UiColorScheme, UiDensity). TEXT/CHECK, not a Postgres ENUM, so out of
-- scope for ENUM_PAIRS: keep both sides in sync by hand.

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
    'The web UI''s language; '''' means not chosen.';
COMMENT ON COLUMN qiita.user.ui_color_scheme IS
    'The web UI''s color scheme; '''' means not chosen, which the web UI shows'
    ' as "Match my device".';
COMMENT ON COLUMN qiita.user.ui_density IS
    'The web UI''s layout density; '''' means not chosen.';
COMMENT ON COLUMN qiita.user.ui_show_cli_commands IS
    'Whether the web UI shows the CLI command under each view.';


-- migrate:down

ALTER TABLE qiita.user
    DROP COLUMN IF EXISTS ui_show_cli_commands,
    DROP COLUMN IF EXISTS ui_density,
    DROP COLUMN IF EXISTS ui_color_scheme,
    DROP COLUMN IF EXISTS ui_language;
