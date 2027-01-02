-- migrate:up

-- The ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on qiita.api_token,
-- and the running API's token checks queue behind that wait. SET LOCAL bounds
-- it for this file's transaction; when it runs out, rerun `make migrate`. The
-- value and the reason for it are those of the migration that adds
-- api_token.origin.
SET LOCAL lock_timeout = '3s';

-- A browser session's CSRF value: the page forms carry it in their
-- `csrf_token` field and page scripts in the `X-Qiita-CSRF` header, and a
-- request authenticated by the session cookie must echo it
-- (`qiita_control_plane.pages.csrf`). Only a browser token has one; the
-- session cookie is accepted only for a token that does. Every existing row
-- is a cli or service token, so none needs a value.
ALTER TABLE qiita.api_token
    ADD COLUMN csrf_value TEXT,
    ADD CONSTRAINT api_token_csrf_value_browser_only_check
        CHECK ((origin = 'browser') = (csrf_value IS NOT NULL));

COMMENT ON COLUMN qiita.api_token.csrf_value IS
    'A browser session''s CSRF value, which requests authenticated by its'
    ' session cookie echo; set exactly when origin is browser.';

-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

-- A browser token without its CSRF value is no session, and the up half's check
-- refuses one, so the down half deletes them: every browser is signed out.
DELETE FROM qiita.api_token WHERE origin = 'browser';

ALTER TABLE qiita.api_token
    DROP CONSTRAINT api_token_csrf_value_browser_only_check,
    DROP COLUMN csrf_value;
