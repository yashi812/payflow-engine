-- PayFlow initial schema (PostgreSQL)

CREATE TABLE payments (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_ref   VARCHAR(255) NOT NULL,
    amount         NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    currency       VARCHAR(3) NOT NULL,
    status         VARCHAR(32) NOT NULL DEFAULT 'initiated',
    gateway        VARCHAR(64),
    gateway_ref    VARCHAR(255),
    failure_reason VARCHAR(255),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_payments_gateway_ref ON payments (gateway_ref);

CREATE TABLE payment_events (
    id           BIGSERIAL PRIMARY KEY,
    payment_id   UUID NOT NULL REFERENCES payments (id) ON DELETE CASCADE,
    event_type   VARCHAR(64) NOT NULL,
    payload      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_payment_events_payment ON payment_events (payment_id, id);

CREATE TABLE gateway_events (
    id           BIGSERIAL PRIMARY KEY,
    provider     VARCHAR(64) NOT NULL,
    event_id     VARCHAR(255) NOT NULL,
    payment_ref  VARCHAR(255) NOT NULL,
    event_type   VARCHAR(64) NOT NULL,
    amount       NUMERIC(18, 2),
    payload      JSONB NOT NULL DEFAULT '{}'::jsonb,
    processed_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_gateway_events_provider_event UNIQUE (provider, event_id)
);

CREATE TABLE idempotency_records (
    key             VARCHAR(255) PRIMARY KEY,
    scope           VARCHAR(64) NOT NULL DEFAULT 'payment.create',
    request_hash    VARCHAR(64) NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'in_flight',
    response_status INTEGER,
    response_body   JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
