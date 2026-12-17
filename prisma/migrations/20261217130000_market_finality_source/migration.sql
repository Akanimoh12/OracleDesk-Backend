-- Record who made a market final (#469): the indexed event or a reconciler repair
SET lock_timeout = '5s';

CREATE TYPE "FinalitySource" AS ENUM ('EVENT', 'RECONCILER');

ALTER TABLE "markets" ADD COLUMN "finalitySource" "FinalitySource";
ALTER TABLE "markets" ADD COLUMN "finalityLedger" INTEGER;

-- Backfill: final markets with a stored MarketResolved event are EVENT-final.
UPDATE "markets" m
SET "finalitySource" = 'EVENT', "finalityLedger" = e."ledger"
FROM "chain_events" e
WHERE m."status" IN ('RESOLVED', 'CANCELLED')
  AND e."eventName" = 'MarketResolved'
  AND e."contractName" = 'marketCore'
  AND (e."params"->>'market_id')::numeric = m."onChainMarketId"::numeric;

-- Other final markets were made final without an event we know of.
UPDATE "markets" SET "finalitySource" = 'RECONCILER', "finalityLedger" = "chainSyncedLedger"
WHERE "status" IN ('RESOLVED', 'CANCELLED') AND "finalitySource" IS NULL;
