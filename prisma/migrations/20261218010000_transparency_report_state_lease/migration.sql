-- Crash-safe staged transparency report job with per-date lease (#418)
SET lock_timeout = '5s';

ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "status" TEXT NOT NULL DEFAULT 'BUILT';
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "bytes" BYTEA NOT NULL DEFAULT ''::bytea;
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "publishTxHash" TEXT;
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "leaseOwner" TEXT;
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "leaseExpiresAt" TIMESTAMPTZ(3);
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "periodStart" TIMESTAMPTZ(3) NOT NULL DEFAULT now();
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "periodEnd" TIMESTAMPTZ(3) NOT NULL DEFAULT now();
ALTER TABLE "transparency_reports" ADD COLUMN IF NOT EXISTS "updatedAt" TIMESTAMPTZ(3) NOT NULL DEFAULT now();

UPDATE "transparency_reports"
SET
  "status" = CASE WHEN "onChainTraceId" IS NOT NULL THEN 'PUBLISHED' ELSE 'DRY_RUN' END,
  "bytes" = convert_to(format('%s', "report"), 'UTF8'),
  "periodStart" = ("date"::date AT TIME ZONE 'UTC'),
  "periodEnd" = (("date"::date + interval '1 day' - interval '1 millisecond') AT TIME ZONE 'UTC'),
  "updatedAt" = COALESCE("createdAt", now())
WHERE "bytes" = ''::bytea;

CREATE INDEX IF NOT EXISTS "transparency_reports_status_idx" ON "transparency_reports"("status");
