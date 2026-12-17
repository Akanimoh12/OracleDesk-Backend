-- Execution state of trader traces (#448): traces of orders that never executed are retracted
SET lock_timeout = '5s';

DO $$ BEGIN
  CREATE TYPE "TraceExecutionState" AS ENUM ('NOT_APPLICABLE', 'AWAITING_EXECUTION', 'EXECUTED', 'RETRACTED');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "executionState" "TraceExecutionState" NOT NULL DEFAULT 'NOT_APPLICABLE';
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "retractedAt" TIMESTAMPTZ(3);
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "retractionReason" TEXT;

-- Backfill trader traces from their trades: executed if any trade executed, retracted if every trade ended without executing
UPDATE "reasoning_traces" t SET "executionState" = 'EXECUTED'
  WHERE t."agentType" = 'TRADER' AND t."executionState" = 'NOT_APPLICABLE'
    AND EXISTS (SELECT 1 FROM "trades" x WHERE x."traceId" = t."id" AND x."status" = 'EXECUTED');
UPDATE "reasoning_traces" t SET "executionState" = 'RETRACTED', "retractedAt" = now(), "retractionReason" = 'backfill: no trade executed'
  WHERE t."agentType" = 'TRADER' AND t."executionState" = 'NOT_APPLICABLE'
    AND EXISTS (SELECT 1 FROM "trades" x WHERE x."traceId" = t."id")
    AND NOT EXISTS (SELECT 1 FROM "trades" x WHERE x."traceId" = t."id" AND x."status" IN ('PENDING', 'EXECUTED'));
