-- Fenced Postgres lease for outbox recovery worker and per-row leases (#389).
SET lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS "worker_leases" (
    "name" TEXT NOT NULL,
    "holder" TEXT NOT NULL,
    "fencing_token" BIGINT NOT NULL DEFAULT 0,
    "expires_at" TIMESTAMPTZ(3) NOT NULL,
    "updatedAt" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "worker_leases_pkey" PRIMARY KEY ("name")
);

ALTER TABLE "chain_transactions"
    ADD COLUMN IF NOT EXISTS "lease_holder" TEXT,
    ADD COLUMN IF NOT EXISTS "lease_expires_at" TIMESTAMPTZ(3);
