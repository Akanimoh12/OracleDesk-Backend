import type { ControlScope, PauseSource } from '../agent-controls.service';

export type AdminSeverity = 'info' | 'pause' | 'critical';
export interface AdminActionInput { contract: string; functionName?: string; topic?: string; matchedOperation?: boolean; }
export interface AdminActionDecision { severity: AdminSeverity; scopes: ControlScope[]; source: PauseSource; reason: string; }

interface Rule { contract: string; severity: AdminSeverity; scopes: ControlScope[]; names: string[]; }

// Contract names match the indexer, event names match the generated specs.
const rules: Rule[] = [
  { contract: 'marketCore', severity: 'critical', scopes: ['ALL'], names: ['TreasuryChanged', 'ResolverChanged', 'AdminTransferred'] },
  { contract: 'marketCore', severity: 'pause', scopes: ['ALL'], names: ['ResolverProposed', 'AdminTransferProposed'] },
  { contract: 'marketCore', severity: 'pause', scopes: ['MARKET_MAKER'], names: ['TreasuryProposed', 'ProtocolFeeShareChanged', 'CollateralEnabledSet'] },
  { contract: 'treasury', severity: 'critical', scopes: ['ALL'], names: ['SuccessorSet', 'AgentRemoved', 'AgentHalted'] },
  {
    contract: 'treasury',
    severity: 'pause',
    scopes: ['ALL'],
    names: [
      'ConfigExecuted', 'ConfigDelaySet', 'AgentPolicySet', 'PricePolicySet', 'ModeChanged',
      'YieldVenueSet', 'AdminOpExecuted', 'DrawdownConfigSet', 'CorrelationCapsExecuted',
    ],
  },
  { contract: 'treasury', severity: 'pause', scopes: ['MARKET_MAKER'], names: ['CreationPolicyUpdated', 'ResolvabilityPolicySet'] },
  // Ordinary depositor flows. They must never pause the agents.
  { contract: 'treasury', severity: 'info', scopes: [], names: ['WithdrawPaid', 'EmergencyWithdrawn'] },
  { contract: 'resolver', severity: 'critical', scopes: ['ALL'], names: ['AdminTransferred'] },
  { contract: 'resolver', severity: 'pause', scopes: ['ALL'], names: ['AdminTransferProposed'] },
  { contract: 'reasoningRegistry', severity: 'critical', scopes: ['ALL'], names: ['AdminTransferred'] },
  { contract: 'reasoningRegistry', severity: 'pause', scopes: ['ALL'], names: ['AdminTransferProposed'] },
];

/** Events that only matter when the named agent is one of ours. */
export const OWN_AGENT_EVENTS: ReadonlySet<string> = new Set(['AgentRemoved', 'AgentHalted']);

export function classifyAdminAction(input: AdminActionInput): AdminActionDecision | null {
  const name = input.functionName ?? input.topic;
  if (!name) return null;
  const rule = rules.find((candidate) => candidate.contract === input.contract && candidate.names.includes(name));
  if (!rule || input.matchedOperation) return null;
  return { severity: rule.severity, scopes: rule.scopes, source: 'chain_admin', reason: `unexpected ${input.contract}.${name}` };
}
