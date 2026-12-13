/**
 * stream-resume-ledger
 *
 * Apply realtime session events idempotently across reconnects, so that a
 * state snapshot followed by delta replay produces the session the server
 * actually sent rather than one with a clause repeated in the middle.
 *
 * See ledger.ts for the reasoning. The short version: event ids do not make
 * replay idempotent, because a snapshot contains deltas the client never
 * received as events, and replay re-sends them with ids the client has never
 * seen. Correctness comes from a per item watermark instead.
 */

export { StreamResumeLedger } from './ledger.js';
export type {
  ApplyOutcome,
  Gap,
  ItemView,
  LedgerOptions,
  LedgerStats,
  Rendered,
  ResumeToken,
} from './ledger.js';

export { validateEvent } from './events.js';
export type {
  EventKind,
  ItemDelta,
  ItemDone,
  ItemStarted,
  SessionEvent,
  SnapshotItem,
  StateSnapshot,
} from './events.js';

export { LedgerError } from './errors.js';
export type { LedgerErrorCode } from './errors.js';

export { AnthropicStreamAdapter, OpenAIResponsesAdapter } from './adapters.js';
