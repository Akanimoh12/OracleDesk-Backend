# SEQUENCE_DIVERGED

## Trigger
`withSourceAccount` threw `ChainError` with code `SEQUENCE_DIVERGED` (and raised a `CRITICAL` `sequence_diverged` ops alert) during a `BAD_SEQUENCE` resync.

## Cause
The Redis sequence cache (`seq:<net>:<account>`) is ahead of the RPC account sequence, **and** the transactional outbox (`chain_transactions`) still has `SIGNED`, `SUBMITTED`, or `PENDING` rows with `sequence > rpcSeq` whose `maxTime` has not yet passed the latest ledger close time (or whose `maxTime` is `NULL`). Lowering the cache while those envelopes can still land would risk reusing a sequence number.

## Response
1. **Wait for `maxTime` to pass** if the pending outbox rows have `maxTime` set. Once the latest ledger `closeTime > maxTime`, the outbox recovery worker will expire any unlanded envelopes and the next `BAD_SEQUENCE` resync will automatically lower the cache.
2. **Inspect the outbox** for the affected `source` account (`SELECT id, status, sequence, max_time, hash FROM chain_transactions WHERE source = '<account>' AND status IN ('SIGNED', 'SUBMITTED', 'PENDING')`).
3. **If a row has `maxTime IS NULL`** and you have verified on-chain/RPC that it will never land, transition it to `EXPIRED` or `FAILED` via the outbox admin console before retrying.
