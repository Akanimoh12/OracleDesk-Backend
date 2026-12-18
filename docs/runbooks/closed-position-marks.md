# Closed Position Stale Marks (`CLOSED_POSITION_STALE_MARK`)

## Trigger
The money-audit invariant `CLOSED_POSITION_STALE_MARK` flags a `CLOSED` or `STOP_LOSS` position whose `closeReason` is `YES_RESOLVED`, `NO_RESOLVED`, or `VOIDED` when:
- `unrealisedPnlRaw` is not `'0'`, or
- `markPriceBps` disagrees with the resolution outcome (`10000` for winning side, `0` for losing side, `5000` for `VOIDED`).

## Cause
A mark-to-market cycle ran concurrently with market finality or a partial exit before guarded `updateMany` writes were introduced (#422), overwriting the final mark values on a closed row.

## Repair
- **Automatic**: When `MONEY_AUDIT_AUTO_REPAIR=true` is enabled on a live audit run, the audit repairs affected rows using `finalityMark(direction, outcome, realisedPnlRaw)`.
- **Manual / Backfill**:
  ```bash
  # Preview affected rows without modifying the database
  npx tsx scripts/repair-closed-position-marks.ts --dry-run

  # Apply finalityMark to all affected rows
  npx tsx scripts/repair-closed-position-marks.ts
  ```
Note: `STOP_LOSS` positions closed by `closePosition` (without a finality `closeReason`) keep their own close mark and are never touched by this repair.
