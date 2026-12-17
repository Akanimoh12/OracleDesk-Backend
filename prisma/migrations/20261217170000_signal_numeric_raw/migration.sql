-- Exact fixed-point values and ledger provenance for price signals (#449)
SET lock_timeout = '5s';

ALTER TABLE "signals" ADD COLUMN IF NOT EXISTS "numericRaw" TEXT;
ALTER TABLE "signals" ADD COLUMN IF NOT EXISTS "numericDecimals" INTEGER;
ALTER TABLE "signals" ADD COLUMN IF NOT EXISTS "ledger" INTEGER;
