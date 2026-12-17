-- Per-run signal snapshot for the generation saga (#468)
SET lock_timeout = '5s';

CREATE TABLE "generation_signal_snapshots" (
    "id" TEXT NOT NULL,
    "runId" TEXT NOT NULL,
    "aggregatedAt" TIMESTAMPTZ(3) NOT NULL,
    "weightSetId" TEXT,
    "weightSetVersion" INTEGER NOT NULL,
    "signalIds" TEXT[],
    "payload" JSONB NOT NULL,
    "contentHash" TEXT NOT NULL,
    "createdAt" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "generation_signal_snapshots_pkey" PRIMARY KEY ("id")
);

CREATE UNIQUE INDEX "generation_signal_snapshots_runId_key" ON "generation_signal_snapshots"("runId");
CREATE INDEX "generation_signal_snapshots_createdAt_idx" ON "generation_signal_snapshots"("createdAt");
