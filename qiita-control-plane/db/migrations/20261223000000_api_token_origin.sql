-- migrate:up

-- Which mint path produced each token, so a revocation can take only one kind
-- (`?kind=` on the revoke-all routes). The values are `TokenOrigin`'s in
-- `qiita_common.auth_constants`.
--
-- The column is nullable: migrations run before the restart, and the code
-- running in between inserts tokens without an origin. The rows that exist
-- when this migration runs are backfilled below.
ALTER TABLE qiita.api_token
    ADD COLUMN origin TEXT
        CONSTRAINT api_token_origin_check CHECK (origin IN ('cli', 'browser', 'service'));

COMMENT ON COLUMN qiita.api_token.origin IS
    'Mint path: cli (a token file for qiita / qiita-admin, or POST /auth/pat),'
    ' browser (a browser session), service (a service account''s token).'
    ' NULL only on rows minted by code that predates the column.';

-- Every token belongs to a user or a service account. A token of any other
-- principal has no origin to assign, so the migration stops instead of
-- guessing one.
DO $$
DECLARE
    n_unassignable BIGINT;
BEGIN
    SELECT count(*) INTO n_unassignable
      FROM qiita.api_token t
     WHERE NOT EXISTS (SELECT 1 FROM qiita.user u WHERE u.principal_idx = t.principal_idx)
       AND NOT EXISTS (SELECT 1 FROM qiita.service_account s
                        WHERE s.principal_idx = t.principal_idx);
    IF n_unassignable > 0 THEN
        RAISE EXCEPTION
            '% api_token row(s) belong to a principal that is neither a user nor a'
            ' service account; cannot assign origin', n_unassignable;
    END IF;
END
$$;

-- Service accounts first, by principal kind (a token's label is set by the
-- admin who mints it, so it does not say which kind of principal holds it).
UPDATE qiita.api_token t
   SET origin = 'service'
  FROM qiita.service_account s
 WHERE s.principal_idx = t.principal_idx;

-- Every token of a user is `cli`: the browser sign-in that predates this
-- migration showed its token for the user to save to the CLI's token file.
UPDATE qiita.api_token t
   SET origin = 'cli'
  FROM qiita.user u
 WHERE u.principal_idx = t.principal_idx
   AND t.origin IS NULL;

-- migrate:down

ALTER TABLE qiita.api_token DROP COLUMN origin;
