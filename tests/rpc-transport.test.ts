import http from 'node:http';
import test from 'node:test';
import assert from 'node:assert/strict';
import { setupTestEnv } from './helpers/env';

setupTestEnv();

test('createRpcServer rejects against a stalling HTTP server within STELLAR_RPC_TRANSPORT_TIMEOUT_MS (#409)', async () => {
  const { createRpcServer } = await import('../src/services/stellar/clients');
  const server = http.createServer((_req, _res) => {
    // Intentionally accept TCP and never respond.
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object');
  const url = `http://127.0.0.1:${addr.port}`;

  try {
    const rpcClient = createRpcServer(url, 'test-stalling', 200);
    const httpDefaults = (rpcClient as unknown as { httpClient?: { defaults?: { timeout?: number } } }).httpClient?.defaults;
    assert.equal(httpDefaults?.timeout, 200, 'httpClient.defaults.timeout must be applied');

    const start = Date.now();
    await assert.rejects(() => rpcClient.getLatestLedger());
    const elapsed = Date.now() - start;
    assert.ok(elapsed < 2_000, `expected fast transport timeout, took ${elapsed}ms`);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test('baseOptions passes the shared bounded rpcServer (#409)', async () => {
  const { baseOptions, rpcServer } = await import('../src/services/stellar/clients');
  const opts = baseOptions('CDUMMYCONTRACT');
  assert.equal((opts as { server?: unknown }).server, rpcServer);
});
