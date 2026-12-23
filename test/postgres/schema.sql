-- notification-router test schema
-- Applied by test/postgres/harness_test.go after testcontainer starts.
-- Mirrors the production schema owned by notification-common.

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- platform-events outbox schema
CREATE TABLE IF NOT EXISTS outbox_events (
    id              uuid        NOT NULL DEFAULT gen_random_uuid(),
    event_type      text        NOT NULL,
    source          text        NOT NULL,
    tenant_id       text,
    subject         text,
    actor           text,
    payload         jsonb       NOT NULL,
    ordering_key    text,
    schema_version  text,
    trace_id        text,
    correlation_id  text,
    published_at    timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS outbox_dead_letters (
    id          uuid        NOT NULL DEFAULT gen_random_uuid(),
    event_id    uuid        NOT NULL,
    reason      text        NOT NULL,
    payload     jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id)
);

-- platform-events inbox / dedup schema
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      text        NOT NULL,
    consumer      text        NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer)
);

-- notification domain tables
-- PostgreSQL has no CREATE TYPE IF NOT EXISTS; use DO blocks instead.
DO $$ BEGIN CREATE TYPE notif_urgency AS ENUM ('normal', 'high', 'critical');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE TYPE delivery_status AS ENUM ('pending', 'held', 'sent', 'delivered', 'failed', 'suppressed', 'cancelled');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE TYPE notif_channel AS ENUM ('in_app', 'email', 'push', 'slack', 'teams');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE TYPE recipient_kind AS ENUM ('user', 'address');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS notifications (
    id              uuid            NOT NULL,
    tenant_id       uuid            NOT NULL,
    user_id         uuid            NOT NULL,
    type_code       text            NOT NULL,
    urgency         notif_urgency   NOT NULL DEFAULT 'normal',
    collapse_key    text            NOT NULL DEFAULT '',
    collapse_count  int             NOT NULL DEFAULT 1,
    title           text            NOT NULL DEFAULT '',
    deep_link       text            NOT NULL DEFAULT '',
    source_event_id uuid            NOT NULL,
    created_at      timestamptz     NOT NULL,
    read_at         timestamptz,
    archived_at     timestamptz,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE IF NOT EXISTS notifications_default
    PARTITION OF notifications DEFAULT;

-- RLS on notifications
ALTER TABLE notifications ENABLE ROW LEVEL SECURITY;
ALTER TABLE notifications FORCE ROW LEVEL SECURITY;

CREATE OR REPLACE FUNCTION rls_check_tenant(tid uuid, tbl text) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER STABLE AS
$$ SELECT current_setting('app.tenant_id', true) = tid::text $$;

DO $$ BEGIN
    CREATE POLICY tenant_isolation ON notifications
        USING (rls_check_tenant(tenant_id, 'notifications'))
        WITH CHECK (rls_check_tenant(tenant_id, 'notifications'));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS notification_deliveries (
    id                      uuid            NOT NULL,
    notification_id         uuid            NOT NULL,
    notification_created_at timestamptz     NOT NULL,
    channel                 notif_channel   NOT NULL,
    target_ref              text            NOT NULL DEFAULT '',
    target_address_enc      bytea,
    status                  delivery_status NOT NULL DEFAULT 'pending',
    hold_until              timestamptz,
    recipient_kind          recipient_kind  NOT NULL DEFAULT 'user',
    credential_link_hash    bytea,
    created_at              timestamptz     NOT NULL DEFAULT now(),
    PRIMARY KEY (id, notification_created_at)
) PARTITION BY RANGE (notification_created_at);

CREATE TABLE IF NOT EXISTS notification_deliveries_default
    PARTITION OF notification_deliveries DEFAULT;

ALTER TABLE notification_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_deliveries FORCE ROW LEVEL SECURITY;

DO $$ BEGIN
    CREATE POLICY tenant_isolation ON notification_deliveries
        USING (EXISTS (
            SELECT 1 FROM notifications n
            WHERE n.id = notification_id
              AND rls_check_tenant(n.tenant_id, 'notification_deliveries')
        ))
        WITH CHECK (EXISTS (
            SELECT 1 FROM notifications n
            WHERE n.id = notification_id
              AND rls_check_tenant(n.tenant_id, 'notification_deliveries')
        ));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS tenant_notification_settings (
    tenant_id        uuid            NOT NULL PRIMARY KEY,
    enabled_channels notif_channel[] NOT NULL DEFAULT ARRAY['in_app','email','push','slack','teams']::notif_channel[],
    suppressed_types text[]          NOT NULL DEFAULT '{}',
    min_urgency      notif_urgency   NOT NULL DEFAULT 'normal',
    status           text            NOT NULL DEFAULT 'active',
    created_at       timestamptz     NOT NULL DEFAULT now(),
    updated_at       timestamptz     NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS email_suppressions (
    id          uuid        NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
    email       text        NOT NULL UNIQUE,
    reason      text        NOT NULL DEFAULT 'manual',
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION email_suppression_find(addr text) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER STABLE AS
$$ SELECT EXISTS (SELECT 1 FROM email_suppressions WHERE email = addr) $$;

CREATE TABLE IF NOT EXISTS push_devices (
    id               uuid        NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
    tenant_id        uuid        NOT NULL,
    user_id          uuid        NOT NULL,
    device_token_hash text       NOT NULL,
    revoked_at       timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS chat_integrations (
    id          uuid        NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
    tenant_id   uuid        NOT NULL,
    platform    text        NOT NULL,
    revoked_at  timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS chat_user_links (
    id               uuid        NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
    tenant_id        uuid        NOT NULL,
    user_id          uuid        NOT NULL,
    integration_id   uuid        NOT NULL REFERENCES chat_integrations(id),
    channel_user_ref text        NOT NULL,
    revoked_at       timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now()
);

-- App role for the notification_router
DO $$ BEGIN
    CREATE ROLE notification_router_test LOGIN PASSWORD 'test';
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

GRANT SELECT ON tenant_notification_settings TO notification_router_test;
GRANT SELECT ON email_suppressions TO notification_router_test;
GRANT SELECT ON push_devices TO notification_router_test;
GRANT SELECT ON chat_integrations TO notification_router_test;
GRANT SELECT ON chat_user_links TO notification_router_test;
GRANT SELECT, INSERT, UPDATE ON notifications TO notification_router_test;
GRANT SELECT, INSERT, UPDATE ON notification_deliveries TO notification_router_test;
-- partitioned table default partitions inherit from parent in PG 16, but be explicit
GRANT SELECT, INSERT, UPDATE ON notifications_default TO notification_router_test;
GRANT SELECT, INSERT, UPDATE ON notification_deliveries_default TO notification_router_test;
GRANT INSERT ON outbox_events TO notification_router_test;
GRANT SELECT, INSERT, DELETE ON processed_events TO notification_router_test;
GRANT EXECUTE ON FUNCTION email_suppression_find TO notification_router_test;
GRANT EXECUTE ON FUNCTION rls_check_tenant TO notification_router_test;
SET app.tenant_id = '';
