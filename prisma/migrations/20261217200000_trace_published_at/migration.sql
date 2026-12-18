-- On-chain publication facts on reasoning_traces, for AgentRevoked selection (#459)
SET lock_timeout = '5s';

ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "publishedAtTs" BIGINT;
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "publishedAt" TIMESTAMP(3);
ALTER TABLE "reasoning_traces" ADD COLUMN IF NOT EXISTS "publisherAgent" TEXT;

CREATE INDEX IF NOT EXISTS "reasoning_traces_publisherAgent_publishedAtTs_idx" ON "reasoning_traces"("publisherAgent", "publishedAtTs");
