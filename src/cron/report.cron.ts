import { logger } from '../lib/logger';
import { prisma } from '../lib/prisma';
import { defaultReportDate, runReportJob } from '../services/transparency-report.service';
import { scheduleJob } from './registry';

const RESUME_AGE_MS = 60 * 60 * 1000;

/** Daily transparency report (#159, #418), at REPORT_CRON (default 00:10 UTC). */
export function startReportCron(): void {
  scheduleJob('transparency-report', async () => {
    const now = new Date();
    const date = defaultReportDate(now);
    const res = await runReportJob(date);
    if ('status' in res && res.status === 'BUSY') {
      logger.info({ date }, 'Transparency report lease held by another instance; skipping');
      return { outcome: 'SKIPPED_LOCK_HELD' };
    }
    logger.info({ date: res.date, cid: (res as any).cid, mode: (res as any).mode, status: (res as any).status }, 'Transparency report job completed');

    // Resume any older incomplete report rows (BUILT | PINNED | PUBLISHING > 1h old).
    const cutoff = new Date(now.getTime() - RESUME_AGE_MS);
    const stale = await prisma.transparencyReport.findMany({
      where: {
        date: { not: date },
        status: { in: ['BUILT', 'PINNED', 'PUBLISHING'] },
        updatedAt: { lt: cutoff },
      },
      select: { date: true },
      orderBy: { date: 'asc' },
      take: 5,
    });
    for (const s of stale) {
      await runReportJob(s.date).catch((err) => {
        logger.warn({ err, date: s.date }, 'Failed to resume stale transparency report');
      });
    }

    return { outcome: 'SUCCESS' };
  });
}
