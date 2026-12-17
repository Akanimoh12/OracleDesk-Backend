import test from 'node:test';
import assert from 'node:assert/strict';
import { classifyAdminAction } from '../src/services/admin-watch/policy';

test('unmatched contract wiring changes are critical and pause all scopes', () => {
  assert.deepEqual(classifyAdminAction({ contract: 'marketCore', topic: 'TreasuryChanged' }), {
    severity: 'critical', scopes: ['ALL'], source: 'chain_admin', reason: 'unexpected marketCore.TreasuryChanged',
  });
});

test('matched console actions are not treated as unexpected', () => {
  assert.equal(classifyAdminAction({ contract: 'marketCore', topic: 'TreasuryChanged', matchedOperation: true }), null);
});

test('depositor withdrawals never pause', () => {
  for (const topic of ['WithdrawPaid', 'EmergencyWithdrawn']) {
    const decision = classifyAdminAction({ contract: 'treasury', topic });
    assert.equal(decision?.severity, 'info');
    assert.deepEqual(decision?.scopes, []);
  }
});
