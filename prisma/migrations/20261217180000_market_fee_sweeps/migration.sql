-- Protocol fee sweeps projected from FeesSweptTo events (#450)
SET lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS "market_fee_sweeps" (
  "id" TEXT NOT NULL,
  "eventId" TEXT NOT NULL,
  "onChainMarketId" BIGINT NOT NULL,
  "marketId" TEXT,
  "recipient" TEXT NOT NULL,
  "expectedRecipient" TEXT NOT NULL,
  "recipientMatches" BOOLEAN NOT NULL,
  "amountRaw" DECIMAL(39,0) NOT NULL,
  "ledger" INTEGER NOT NULL,
  "txHash" TEXT,
  "createdAt" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT "market_fee_sweeps_pkey" PRIMARY KEY ("id")
);

CREATE UNIQUE INDEX IF NOT EXISTS "market_fee_sweeps_eventId_key" ON "market_fee_sweeps"("eventId");
CREATE INDEX IF NOT EXISTS "market_fee_sweeps_onChainMarketId_idx" ON "market_fee_sweeps"("onChainMarketId");
CREATE INDEX IF NOT EXISTS "market_fee_sweeps_recipientMatches_idx" ON "market_fee_sweeps"("recipientMatches");
