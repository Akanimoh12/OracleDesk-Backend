-- External runtime treasury fills attribution (#392)
SET lock_timeout = '5s';

DO $$ BEGIN
  CREATE TYPE "TradeOrigin" AS ENUM ('BACKEND', 'EXTERNAL_RUNTIME');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE "ExternalFillStatus" AS ENUM ('BACKEND', 'ATTRIBUTED', 'ORPHAN_MARKET');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

ALTER TABLE "trades" ADD COLUMN IF NOT EXISTS "origin" "TradeOrigin" NOT NULL DEFAULT 'BACKEND';
ALTER TABLE "positions" ADD COLUMN IF NOT EXISTS "origin" "TradeOrigin" NOT NULL DEFAULT 'BACKEND';

CREATE TABLE IF NOT EXISTS "external_treasury_fills" (
  "chainEventId" TEXT NOT NULL,
  "txHash" TEXT NOT NULL,
  "onChainMarketId" BIGINT NOT NULL,
  "outcome" "TradeDirection" NOT NULL,
  "isBuy" BOOLEAN NOT NULL,
  "collateralRaw" DECIMAL(39, 0) NOT NULL,
  "sharesRaw" DECIMAL(39, 0) NOT NULL,
  "feeRaw" DECIMAL(39, 0) NOT NULL,
  "overflowSharesRaw" DECIMAL(39, 0),
  "agent" TEXT,
  "status" "ExternalFillStatus" NOT NULL,
  "positionId" TEXT,
  "ledger" INTEGER NOT NULL,
  "createdAt" TIMESTAMPTZ(3) NOT NULL DEFAULT now(),

  CONSTRAINT "external_treasury_fills_pkey" PRIMARY KEY ("chainEventId")
);

CREATE INDEX IF NOT EXISTS "external_treasury_fills_status_idx" ON "external_treasury_fills"("status");
CREATE INDEX IF NOT EXISTS "external_treasury_fills_txHash_idx" ON "external_treasury_fills"("txHash");
