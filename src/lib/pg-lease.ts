import type { Prisma } from '@prisma/client';
import { prisma } from './prisma';

export interface PgLease {
  name: string;
  holder: string;
  token: bigint;
  ttlMs: number;
}

export class LeaseLostError extends Error {
  readonly code = 'OUTBOX_LEASE_LOST';

  constructor(name: string, holder?: string) {
    super(holder ? `Postgres lease "${name}" lost for holder ${holder}` : `Postgres lease "${name}" lost`);
    this.name = 'LeaseLostError';
  }
}

export type LeaseDb = Pick<typeof prisma, '$queryRaw' | '$executeRaw'>;

/**
 * Acquires a named Postgres lease with a monotonically increasing BIGINT
 * fencing token using database time (`now()`). Returns `null` when another
 * holder's lease is still live.
 */
export async function acquireLease(
  name: string,
  holder: string,
  ttlMs: number,
  db: LeaseDb = prisma,
): Promise<PgLease | null> {
  const rows = await db.$queryRaw<Array<{ fencing_token: bigint }>>`
    INSERT INTO worker_leases (name, holder, fencing_token, expires_at, "updatedAt")
    VALUES (${name}, ${holder}, 1, now() + (${ttlMs} * interval '1 millisecond'), now())
    ON CONFLICT (name) DO UPDATE
      SET holder = EXCLUDED.holder,
          fencing_token = worker_leases.fencing_token + 1,
          expires_at = EXCLUDED.expires_at,
          "updatedAt" = now()
      WHERE worker_leases.expires_at < now()
    RETURNING fencing_token
  `;
  return rows[0] ? { name, holder, token: BigInt(rows[0].fencing_token), ttlMs } : null;
}

/**
 * Extends a live lease only if the caller's fencing token is still current
 * and the lease has not expired.
 */
export async function renewLease(lease: PgLease, db: LeaseDb = prisma): Promise<boolean> {
  const updated = await db.$executeRaw`
    UPDATE worker_leases
    SET expires_at = now() + (${lease.ttlMs} * interval '1 millisecond'),
        "updatedAt" = now()
    WHERE name = ${lease.name}
      AND fencing_token = ${lease.token}
      AND expires_at > now()
  `;
  return Number(updated) > 0;
}

/**
 * Atomically expires the lease if the caller's fencing token is still current.
 */
export async function releaseLease(lease: PgLease, db: LeaseDb = prisma): Promise<boolean> {
  const updated = await db.$executeRaw`
    UPDATE worker_leases
    SET expires_at = now(),
        "updatedAt" = now()
    WHERE name = ${lease.name}
      AND fencing_token = ${lease.token}
  `;
  return Number(updated) > 0;
}

/**
 * Verifies inside an interactive transaction that `lease` is still live and
 * holds the current fencing token. `FOR SHARE` blocks a concurrent takeover
 * UPDATE until this transaction commits.
 */
export async function assertLeaseHeld(
  tx: Prisma.TransactionClient | LeaseDb,
  lease: PgLease,
): Promise<void> {
  const rows = await tx.$queryRaw<Array<{ fencing_token: bigint; live: boolean }>>`
    SELECT fencing_token, (expires_at > now()) AS live
    FROM worker_leases
    WHERE name = ${lease.name}
    FOR SHARE
  `;
  const row = rows[0];
  if (!row || !row.live || BigInt(row.fencing_token) !== lease.token) {
    throw new LeaseLostError(lease.name, lease.holder);
  }
}

/** Returns the database server's current timestamp. */
export async function dbNow(db: LeaseDb = prisma): Promise<Date> {
  const rows = await db.$queryRaw<Array<{ now: Date }>>`SELECT now() AS now`;
  return rows[0].now;
}
