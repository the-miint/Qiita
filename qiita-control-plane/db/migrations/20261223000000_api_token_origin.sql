-- migrate:up

-- Which mint path produced each token, so a revocation can take only one kind
-- (`?kind=` on the revoke-all routes). The values are `TokenOrigin`'s in
-- `qiita_common.auth_constants`.
ALTER TABLE qiita.api_token
    ADD COLUMN origin TEXT
        CONSTRAINT api_token_origin_check CHECK (origin IN ('cli', 'browser', 'service'));

COMMENT ON COLUMN qiita.api_token.origin IS
    'Mint path: cli (a token file for qiita / qiita-admin, or POST /auth/pat),'
    ' browser (a browser session), service (a service account''s token).'
    ' An INSERT that leaves it NULL gets qiita.api_token_origin_for_principal().';

-- The origin a token gets when nothing names one, from the kind of principal
-- that holds it: a service account's token is `service`, a user's is `cli`
-- (the only user tokens minted before this column existed were command-line
-- tokens; the browser sign-in of that time showed its token for the user to
-- save to the CLI's token file). A principal that is neither has no origin to
-- assign, so this raises instead of guessing one. The fill trigger and the
-- backfill below both use it.
CREATE FUNCTION qiita.api_token_origin_for_principal(p_principal_idx BIGINT)
RETURNS TEXT AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM qiita.service_account WHERE principal_idx = p_principal_idx) THEN
        RETURN 'service';
    END IF;
    IF EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = p_principal_idx) THEN
        RETURN 'cli';
    END IF;
    RAISE EXCEPTION
        'principal % is neither a user nor a service account; cannot assign an'
        ' api_token origin', p_principal_idx;
END;
$$ LANGUAGE plpgsql STABLE;

-- Migrations run before the restart, and the code running in between inserts
-- tokens without an origin. This fills it, so those inserts succeed under the
-- NOT NULL below.
CREATE FUNCTION qiita.tg_api_token_fill_origin() RETURNS trigger AS $$
BEGIN
    IF NEW.origin IS NULL THEN
        NEW.origin := qiita.api_token_origin_for_principal(NEW.principal_idx);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER api_token_fill_origin
    BEFORE INSERT ON qiita.api_token
    FOR EACH ROW EXECUTE FUNCTION qiita.tg_api_token_fill_origin();

UPDATE qiita.api_token
   SET origin = qiita.api_token_origin_for_principal(principal_idx)
 WHERE origin IS NULL;

ALTER TABLE qiita.api_token ALTER COLUMN origin SET NOT NULL;

-- migrate:down

DROP TRIGGER api_token_fill_origin ON qiita.api_token;
DROP FUNCTION qiita.tg_api_token_fill_origin();
DROP FUNCTION qiita.api_token_origin_for_principal(BIGINT);
ALTER TABLE qiita.api_token DROP COLUMN origin;
