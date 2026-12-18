-- Stable signal ids that grounded each market proposal (#463)
SET lock_timeout = '5s';

ALTER TABLE "markets" ADD COLUMN IF NOT EXISTS "groundingSignalIds" TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];
