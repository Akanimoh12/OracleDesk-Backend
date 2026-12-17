import { prisma } from '../../lib/prisma';
import { pauseAgent } from '../agent-controls.service';
import { agentAddresses } from '../stellar/clients';
import { innerHashForTx } from '../stellar/outbox';
import type { DecodedEvent } from '../indexer.service';
import { classifyAdminAction, OWN_AGENT_EVENTS } from './policy';

/** Older events come from backfills and restore replays, not a live change. */
const MAX_EVENT_AGE_MS = 60 * 60 * 1000;
const NEVER_SUBMITTED = ['PREPARED', 'CANCELLED', 'EXPIRED'];

/** Whether the transaction is one our treasury console submitted. */
async function isConsoleOperation(txHash: string): Promise<boolean> {
  // Fee-bumped submissions report the outer hash; the console stores the inner.
  const inner = await innerHashForTx(txHash).catch(() => null);
  const operation = await prisma.adminOperation.findFirst({
    where: { txHash: { in: inner ? [txHash, inner] : [txHash] }, status: { notIn: NEVER_SUBMITTED } },
    select: { id: true },
  });
  return operation !== null;
}

export async function evaluateAdminEvent(event: DecodedEvent, now = Date.now()): Promise<void> {
  const decision = classifyAdminAction({ contract: event.contractName, topic: event.eventName });
  if (!decision || decision.severity === 'info') return;
  if (now - Date.parse(event.ledgerClosedAt) > MAX_EVENT_AGE_MS) return;
  if (OWN_AGENT_EVENTS.has(event.eventName) && !Object.values(agentAddresses()).includes(String(event.params.agent))) return;
  if (await isConsoleOperation(event.txHash)) return;

  for (const scope of decision.scopes) {
    await pauseAgent(scope, {
      source: decision.source,
      reason: `${decision.reason} (tx ${event.txHash})`,
      actor: 'admin-watch',
    });
  }
}
