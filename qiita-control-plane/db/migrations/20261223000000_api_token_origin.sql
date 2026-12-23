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
-- (every user token a route mints is a `cli` one: `qiita login`'s and
-- `qiita-admin login`'s, the one the web sign-in page shows to save to
-- ~/.qiita/token, and POST /auth/pat's; no route mints a `browser` token).
-- A principal that is neither has no origin to assign, so this raises
-- instead of guessing one. The fill trigger and the backfill below both use it.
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

-- Fills `origin` on an insert from code that predates the column: the old code
-- still running between `make migrate` and the restart inserts tokens without
-- one, which the NOT NULL below would refuse. A later migration drops this
-- trigger and its function once no such code runs; an insert without `origin`
-- then fails on the NOT NULL.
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
