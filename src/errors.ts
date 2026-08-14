/**
 * Every refusal in this module names three things: what the stream did,
 * why that is not resolvable from here, and what the caller should change.
 *
 * The reason for the extra words is that all of the interesting failures in
 * resumable streaming are silent by default. A duplicated clause in the
 * middle of a message does not throw, does not fail a schema check, and does
 * not look wrong to anything except a human reading the output. By the time
 * anyone notices, the event that caused it is long gone from the socket log.
 * So when this ledger can tell that the stream is contradicting itself, it
 * stops at the exact event and says so, rather than producing plausible text
 * built on an assumption it had no right to make.
 */

export type LedgerErrorCode =
  /** An event did not have the shape the protocol requires. */
  | 'invalidEvent'
  /** A delta or a done arrived for an item whose position is unknown. */
  | 'unknownItem'
  /** Two items claim the same ordinal, or one item changed its ordinal. */
  | 'ordinalConflict'
  /** A snapshot item did not declare how much of the stream it contains. */
  | 'snapshotWatermarkMissing'
  /** A snapshot omitted an item this ledger already knows about. */
  | 'snapshotIncomplete'
  /** A snapshot rewrote text the ledger had already applied. */
  | 'snapshotDiverged'
  /** The same itemSeq was delivered twice with different text. */
  | 'conflictingDelta'
  /** item.done was delivered twice for one item with different final seqs. */
  | 'conflictingDone'
  /** A delta arrived past the final seq the server already declared. */
  | 'postFinalDelta'
  /** item.done declared a final seq behind text the ledger already applied. */
  | 'finalSeqBehind'
  /** Too many deltas are stacked up behind one unfilled gap. */
  | 'pendingOverflow'
  /** finalText or finish was called while the session still has holes. */
  | 'incompleteSession'
  /** The ledger was constructed with options that cannot be honoured. */
  | 'badConfig';

export class LedgerError extends Error {
  constructor(
    message: string,
    readonly code: LedgerErrorCode,
  ) {
    super(message);
    this.name = 'LedgerError';
  }
}

/**
 * A short, quoted window of a string around an offset.
 *
 * Divergence errors are useless without the text, and unreadable with all of
 * it, because the strings involved are whole assistant messages. Twenty four
 * characters on each side is enough to recognise the sentence.
 */
export function excerpt(value: string, at: number, radius = 24): string {
  const start = Math.max(0, at - radius);
  const end = Math.min(value.length, at + radius);
  const lead = start > 0 ? '...' : '';
  const tail = end < value.length ? '...' : '';
  return `${lead}${JSON.stringify(value.slice(start, end)).slice(1, -1)}${tail}`;
}

/**
 * The first offset at which two strings differ, or the length of the shorter
 * one when one is a prefix of the other.
 */
export function firstDifference(a: string, b: string): number {
  const shared = Math.min(a.length, b.length);
  for (let i = 0; i < shared; i += 1) {
    if (a[i] !== b[i]) return i;
  }
  return shared;
}

/** Renders a small set of numbers for an error message, without a trailing tail of noise. */
export function formatSeqList(seqs: readonly number[], limit = 8): string {
  if (seqs.length === 0) return 'none';
  const shown = seqs.slice(0, limit).join(', ');
  return seqs.length > limit ? `${shown} and ${seqs.length - limit} more` : shown;
}
