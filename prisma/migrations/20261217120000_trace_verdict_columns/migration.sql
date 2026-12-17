-- Registry verdict columns on reasoning_traces (#467); IF NOT EXISTS because earlier migrations may have added some
SET lock_timeout = '5s';

ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "verdict" TEXT;
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "verdictReason" TEXT;
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "verdictEffectiveFrom" BIGINT;
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "verdictCheckedAt" TIMESTAMP(3);
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "verdictVersion" INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS "reasoning_traces_verdict_verdictCheckedAt_idx" ON "reasoning_traces"("verdict", "verdictCheckedAt");
