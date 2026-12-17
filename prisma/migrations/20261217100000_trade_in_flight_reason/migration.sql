SET lock_timeout = '5s';

ALTER TYPE "AgentDecisionReason" ADD VALUE IF NOT EXISTS 'TRADE_IN_FLIGHT';
