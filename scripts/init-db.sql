-- Local dev bootstrap for the notification database.
--
-- Creates the two DB roles the LLD calls out (§4.3, §4.4, RLS-4):
--   notification_router    — the runtime app role. RLS enforced (NO BYPASSRLS).
--   notification_migrator  — the Helm hook migration role. HAS BYPASSRLS.
--
-- It runs as the compose superuser (POSTGRES_USER=postgres). Neither role is
-- a superuser: a superuser bypasses RLS, so an app connecting as one would
-- never exercise the tenant policies.

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'notification_router') THEN
    CREATE ROLE notification_router LOGIN PASSWORD 'devpassword' NOSUPERUSER NOBYPASSRLS;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'notification_migrator') THEN
    -- BYPASSRLS is only meaningful when the connection actually authenticates
    -- as this role. RLS still applies to notification_router connections.
    -- notification-router itself NEVER connects as this role (RUN_MIGRATIONS=false
    -- at runtime); it is used exclusively by notification-api's Helm pre-install/
    -- pre-upgrade hook running notification-common migrations.
    CREATE ROLE notification_migrator LOGIN PASSWORD 'devpassword' BYPASSRLS;
    GRANT ALL PRIVILEGES ON DATABASE notification TO notification_migrator;
  END IF;
END
$$;

-- Extensions — declared here so a fresh dev DB has them before migrations
-- run. Migrations idempotently re-declare via CREATE EXTENSION IF NOT EXISTS.
CREATE EXTENSION IF NOT EXISTS citext;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Baseline privileges. The app role owns nothing at first — migrations run
-- as notification_migrator (via SYSTEM_DATABASE_URL in notification-api's
-- Helm hook), which owns what they create and GRANTs specific privileges to
-- notification_router inside each migration. Postgres 15+ no longer lets
-- PUBLIC create in schema public, so the migrator needs CREATE there explicitly.
GRANT CONNECT ON DATABASE notification TO notification_router;
GRANT USAGE ON SCHEMA public TO notification_router;
GRANT USAGE, CREATE ON SCHEMA public TO notification_migrator;
