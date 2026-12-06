-- migrate:up

-- =============================================================================
-- ROLE-TYPED FK TRIGGER TAKES ITS PRINCIPAL LOCK SHARED
-- =============================================================================
--
-- tg_principal_must_be_user locks the principal it checks so that a write
-- naming a user and a DELETE of that user's qiita.user row cannot both pass on
-- a snapshot taken before the other committed. It took the lock exclusive,
-- which also made two writes naming the same user wait on each other, though
-- neither can invalidate the other's check. A transaction that creates rows
-- owned by one user and stays open (a first ENA import registers its study and
-- biosamples in one transaction) therefore held every other write naming that
-- user, other imports by the same submitter included, past the app pool's
-- command_timeout.
--
-- The consumer side now takes the lock shared. The DELETE side
-- (tg_user_role_ref_blocks_delete) and the subtype inserts
-- (tg_principal_subtype_exclusion) keep taking it exclusive, so each still
-- waits for, and is waited on by, every consumer write naming that principal.
-- Only this one line of the function changes.
CREATE OR REPLACE FUNCTION qiita.tg_principal_must_be_user() RETURNS trigger AS $$
DECLARE
    column_name TEXT := TG_ARGV[0];
    new_value   BIGINT;
BEGIN
    EXECUTE format('SELECT ($1).%I', column_name) INTO new_value USING NEW;

    -- Nullable role columns: a NULL is allowed here; column NOT NULL is
    -- enforced separately by the column declaration where wanted.
    IF new_value IS NULL THEN
        RETURN NEW;
    END IF;

    -- Skip if the column value didn't change on UPDATE (ON UPDATE OF
    -- already filters by column-touched, but the column may be in the
    -- SET clause without a real value change). The lookup is cheap; the
    -- early return saves the lock + EXISTS pair.
    IF TG_OP = 'UPDATE' THEN
        DECLARE
            old_value BIGINT;
        BEGIN
            EXECUTE format('SELECT ($1).%I', column_name) INTO old_value USING OLD;
            IF old_value IS NOT DISTINCT FROM new_value THEN
                RETURN NEW;
            END IF;
        END;
    END IF;

    PERFORM pg_advisory_xact_lock_shared(new_value);

    IF NOT EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = new_value) THEN
        -- The substring 'user-kind principal' is matched by the route layer
        -- (qiita_control_plane.routes.biosample._OWNER_TRIGGER_RAISE_MARKER)
        -- to map this trigger error to a 422; if the format string changes,
        -- update the route constant in lockstep.
        RAISE EXCEPTION
            '%.% must reference a user-kind principal; principal_idx=% has no qiita.user row',
            TG_TABLE_NAME, column_name, new_value;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- migrate:down

CREATE OR REPLACE FUNCTION qiita.tg_principal_must_be_user() RETURNS trigger AS $$
DECLARE
    column_name TEXT := TG_ARGV[0];
    new_value   BIGINT;
BEGIN
    EXECUTE format('SELECT ($1).%I', column_name) INTO new_value USING NEW;

    -- Nullable role columns: a NULL is allowed here; column NOT NULL is
    -- enforced separately by the column declaration where wanted.
    IF new_value IS NULL THEN
        RETURN NEW;
    END IF;

    -- Skip if the column value didn't change on UPDATE (ON UPDATE OF
    -- already filters by column-touched, but the column may be in the
    -- SET clause without a real value change). The lookup is cheap; the
    -- early return saves the lock + EXISTS pair.
    IF TG_OP = 'UPDATE' THEN
        DECLARE
            old_value BIGINT;
        BEGIN
            EXECUTE format('SELECT ($1).%I', column_name) INTO old_value USING OLD;
            IF old_value IS NOT DISTINCT FROM new_value THEN
                RETURN NEW;
            END IF;
        END;
    END IF;

    PERFORM pg_advisory_xact_lock(new_value);

    IF NOT EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = new_value) THEN
        -- The substring 'user-kind principal' is matched by the route layer
        -- (qiita_control_plane.routes.biosample._OWNER_TRIGGER_RAISE_MARKER)
        -- to map this trigger error to a 422; if the format string changes,
        -- update the route constant in lockstep.
        RAISE EXCEPTION
            '%.% must reference a user-kind principal; principal_idx=% has no qiita.user row',
            TG_TABLE_NAME, column_name, new_value;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
