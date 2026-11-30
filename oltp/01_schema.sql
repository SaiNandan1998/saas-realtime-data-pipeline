-- Operational (OLTP) database of the SaaS app. Debezium streams every change via logical replication.
CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE app.accounts (
    account_id   text PRIMARY KEY,
    account_name text NOT NULL,
    segment      text NOT NULL CHECK (segment IN ('SMB', 'Mid-Market', 'Enterprise')),
    region       text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.subscriptions (
    subscription_id text PRIMARY KEY,
    account_id      text NOT NULL REFERENCES app.accounts,
    plan_name       text NOT NULL CHECK (plan_name IN ('Starter', 'Growth', 'Enterprise')),
    seats           integer NOT NULL,
    mrr             numeric(12, 2) NOT NULL,
    status          text NOT NULL CHECK (status IN ('active', 'cancelled')),
    started_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.invoices (
    invoice_id  text PRIMARY KEY,
    account_id  text NOT NULL REFERENCES app.accounts,
    amount      numeric(12, 2) NOT NULL,
    status      text NOT NULL CHECK (status IN ('open', 'paid', 'overdue')),
    issued_at   timestamptz NOT NULL,
    paid_at     timestamptz,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.support_tickets (
    ticket_id          text PRIMARY KEY,
    account_id         text NOT NULL REFERENCES app.accounts,
    priority           text NOT NULL CHECK (priority IN ('P1', 'P2', 'P3', 'P4')),
    status             text NOT NULL CHECK (status IN ('open', 'responded', 'resolved')),
    created_at         timestamptz NOT NULL,
    first_response_at  timestamptz,
    resolved_at        timestamptz,
    updated_at         timestamptz NOT NULL DEFAULT now()
);

-- Full before-images so updates/deletes carry the complete row in the change event.
ALTER TABLE app.subscriptions   REPLICA IDENTITY FULL;
ALTER TABLE app.invoices        REPLICA IDENTITY FULL;
ALTER TABLE app.support_tickets REPLICA IDENTITY FULL;
ALTER TABLE app.accounts        REPLICA IDENTITY FULL;

CREATE PUBLICATION dbz_publication FOR TABLE app.accounts, app.subscriptions, app.invoices, app.support_tickets;
