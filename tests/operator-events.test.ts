import test from 'node:test';
import assert from 'node:assert/strict';
import type { Server } from 'socket.io';
import { setupTestEnv } from './helpers/env';

setupTestEnv();

test('the pause reason goes to admins only and operator events cannot be broadcast (#480)', async () => {
  const { emitAgentControl, assertPublic } = await import('../src/lib/socket-auth');
  const admins: unknown[][] = [];
  const everyone: unknown[][] = [];
  const io = {
    to: (room: string) => ({ emit: (...args: unknown[]) => admins.push([room, ...args]) }),
    emit: (...args: unknown[]) => everyone.push(args),
  } as unknown as Server;
  const payload = { scope: 'TRADER', paused: true, reason: 'operator note', until: null };

  emitAgentControl(io, payload);

  assert.deepEqual(admins, [['admins', 'AGENT_CONTROL_CHANGED', payload]]);
  assert.deepEqual(everyone, [['AGENT_STATUS', { scope: 'TRADER', paused: true, until: null }]]);
  assert.throws(() => assertPublic('AGENT_CONTROL_CHANGED'), /operator event/);
});
