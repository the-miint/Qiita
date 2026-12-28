-- migrate:up

-- The first ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on
-- qiita.api_token, and every query on the table, the running API's token
-- checks included, queues behind that wait. dbmate runs this file as one
-- transaction, so SET LOCAL bounds each lock wait in it: behind a long
-- transaction the migration fails after 3s instead of holding the API's
-- queries; rerun `make migrate`. 3s is the bound the API sets on its own
-- metadata-table locks (`METADATA_LOCK_TIMEOUT_MS`), and under the pool's 10s
-- `command_timeout` (`db.get_pool`), so a query queued behind the wait is not
-- failed by its own timeout first. It does not bound the backfill, which runs
-- once the lock is held.
SET LOCAL lock_timeout = '3s';

-- Which mint path produced each token. `TokenOrigin` in
-- `qiita_common.auth_constants` lists the values and says what selects on them.
ALTER TABLE qiita.api_token
    ADD COLUMN origin TEXT
        CONSTRAINT api_token_origin_check CHECK (origin IN ('cli', 'browser', 'service'));

COMMENT ON COLUMN qiita.api_token.origin IS
    'Mint path: cli (a token file for qiita / qiita-admin, or POST /auth/pat),'
    ' browser (a browser session), service (a service account''s token).'
    ' An INSERT that leaves it NULL gets qiita.api_token_origin_for_principal().';

-- The origin a token gets when nothing names one, from the kind of principal
-- that holds it: a service account's token is `service`, a user's is `cli`.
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

-- Fills `origin` from qiita.api_token_origin_for_principal() on an insert that
-- leaves it NULL, as code that predates the column does (the old code still
-- running between `make migrate` and the restart); the NOT NULL below would
-- refuse such an insert. An insert that names an origin keeps it.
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

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

DROP TRIGGER api_token_fill_origin ON qiita.api_token;
DROP FUNCTION qiita.tg_api_token_fill_origin();
DROP FUNCTION qiita.api_token_origin_for_principal(BIGINT);
ALTER TABLE qiita.api_token DROP COLUMN origin;
