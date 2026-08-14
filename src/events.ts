/**
 * The event shapes this ledger accepts, and the runtime validation that
 * enforces them.
 *
 * The validation is not decoration. These events arrive as parsed JSON off a
 * socket, so the compiler has checked nothing about them, and the two fields
 * that make resumption correct (itemSeq on every delta, appliedThrough on
 * every snapshot item) are exactly the two fields a server is most likely to
 * omit. A missing itemSeq degrades silently into arrival ordering and a
 * missing appliedThrough degrades silently into double application, so both
 * are checked here and both are fatal.
 */

import { LedgerError } from './errors.js';

/**
 * Announces an item and, critically, fixes its position in the session.
 *
 * Deltas do not carry an ordinal. That is deliberate: the position of an item
 * relative to its siblings is decided once, when the item is created, and a
 * per delta ordinal would give the stream a way to contradict itself halfway
 * through a message.
 */
export interface ItemStarted {
  kind: 'item.started';
  eventId: string;
  itemId: string;
  /** Position of this item in the rendered session. Unique across items. */
  ordinal: number;
  /** Server wall clock in milliseconds. Recorded, never used for ordering. */
  serverTime?: number;
}

/**
 * One chunk of text for one item.
 *
 * `itemSeq` is per item and contiguous starting at 1. Per item rather than
 * global because a global counter forces the client to receive every item's
 * deltas in order to advance, and items on a realtime session are genuinely
 * concurrent. Contiguous because a hole in the sequence is the only signal
 * that a delta is still in flight, and a sparse sequence removes that signal.
 */
export interface ItemDelta {
  kind: 'item.delta';
  eventId: string;
  itemId: string;
  itemSeq: number;
  text: string;
  serverTime?: number;
}

/**
 * Declares that an item will produce no delta after `finalSeq`.
 *
 * This event routinely arrives after the first delta of the next item, which
 * is why nothing in this module treats arrival order as session order.
 * `finalSeq` is 0 for an item that produced no text at all.
 */
export interface ItemDone {
  kind: 'item.done';
  eventId: string;
  itemId: string;
  finalSeq: number;
  serverTime?: number;
}

export interface SnapshotItem {
  itemId: string;
  ordinal: number;
  /** The item's text as of the cut. */
  text: string;
  /**
   * The itemSeq of the last delta folded into `text`, or 0 for none.
   *
   * This is the field the whole module turns on. Without it the client knows
   * the snapshot's text but not which deltas produced it, and replay after a
   * reconnect will hand it deltas that are already inside that text, carrying
   * event ids it has never seen.
   */
  appliedThrough: number;
  done: boolean;
}

/**
 * The server's view of the session at a point in time, sent on reconnect.
 *
 * A snapshot must list every item the session has, not only the active one,
 * because the ledger uses absence to detect a truncated or stale snapshot.
 */
export interface StateSnapshot {
  kind: 'snapshot';
  eventId: string;
  items: SnapshotItem[];
  serverTime?: number;
}

export type SessionEvent = ItemStarted | ItemDelta | ItemDone | StateSnapshot;

export type EventKind = SessionEvent['kind'];

const KINDS: readonly string[] = ['item.started', 'item.delta', 'item.done', 'snapshot'];

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function requireString(value: unknown, field: string, where: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new LedgerError(
      `The field "${field}" on ${where} must be a non empty string, but it was ${describe(value)}. ` +
        `The ledger uses it to identify the event or the item it belongs to, and an empty or missing value ` +
        `would make two unrelated events look like the same one. Fix the serializer on the sending side so ` +
        `that "${field}" is always populated.`,
      'invalidEvent',
    );
  }
  return value;
}

function requireInteger(value: unknown, field: string, where: string, minimum: number): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < minimum) {
    throw new LedgerError(
      `The field "${field}" on ${where} must be an integer of at least ${minimum}, but it was ${describe(value)}. ` +
        `Sequence and ordinal fields are compared with greater than and less than on every event, and a ` +
        `fractional, negative, or NaN value makes every one of those comparisons false, which would silently ` +
        `disable the duplicate suppression this ledger exists to provide. Send a whole number.`,
      'invalidEvent',
    );
  }
  return value;
}

function describe(value: unknown): string {
  if (value === undefined) return 'absent';
  if (value === null) return 'null';
  if (typeof value === 'string') return `the string ${JSON.stringify(value)}`;
  if (typeof value === 'number') return `the number ${String(value)}`;
  if (Array.isArray(value)) return `an array of length ${value.length}`;
  return `a value of type ${typeof value}`;
}

function readServerTime(raw: Record<string, unknown>, where: string): number | undefined {
  const value = raw['serverTime'];
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new LedgerError(
      `The field "serverTime" on ${where} must be a finite number of milliseconds when it is present, but it ` +
        `was ${describe(value)}. The ledger never orders events by this field, but it does report disagreements ` +
        `between wall clock order and sequence order, and it cannot do that with a value it cannot compare. ` +
        `Send a finite timestamp or omit the field entirely.`,
      'invalidEvent',
    );
  }
  return value;
}

function validateSnapshotItem(raw: unknown, index: number): SnapshotItem {
  const where = `snapshot item at index ${index}`;
  if (!isPlainObject(raw)) {
    throw new LedgerError(
      `The ${where} must be an object with itemId, ordinal, text, appliedThrough, and done, but it was ` +
        `${describe(raw)}. A snapshot entry is the only description the client gets of an item it may have ` +
        `missed entirely, so a malformed entry cannot be skipped. Fix the snapshot serializer.`,
      'invalidEvent',
    );
  }
  const itemId = requireString(raw['itemId'], 'itemId', where);
  const ordinal = requireInteger(raw['ordinal'], 'ordinal', `${where} (itemId ${JSON.stringify(itemId)})`, 0);
  const text = raw['text'];
  if (typeof text !== 'string') {
    throw new LedgerError(
      `The field "text" on ${where} (itemId ${JSON.stringify(itemId)}) must be a string, but it was ` +
        `${describe(text)}. An item that has produced no text yet must send an empty string, because absent ` +
        `and empty mean different things here: absent would let the ledger treat the snapshot as covering ` +
        `content it does not actually carry. Send "" for an item with no text.`,
      'invalidEvent',
    );
  }
  const appliedThrough = raw['appliedThrough'];
  if (typeof appliedThrough !== 'number' || !Number.isInteger(appliedThrough) || appliedThrough < 0) {
    throw new LedgerError(
      `The snapshot entry for item ${JSON.stringify(itemId)} does not declare a usable "appliedThrough", so ` +
        `there is no way to know which deltas its text already contains. Replay after a reconnect re-sends the ` +
        `deltas that were emitted before the snapshot was cut, and those deltas carry event ids this client has ` +
        `never seen, so deduplicating by event id will append them a second time and a word or a clause will ` +
        `appear twice in the middle of the item. Set "appliedThrough" on every snapshot item to the itemSeq of ` +
        `the last delta folded into that item's text, or 0 when no delta has been folded in yet, and send the ` +
        `snapshot again. It was ${describe(appliedThrough)}.`,
      'snapshotWatermarkMissing',
    );
  }
  const done = raw['done'];
  if (typeof done !== 'boolean') {
    throw new LedgerError(
      `The field "done" on ${where} (itemId ${JSON.stringify(itemId)}) must be a boolean, but it was ` +
        `${describe(done)}. The ledger uses it to decide whether an item can still grow, and treating a missing ` +
        `value as false would leave a finished session waiting forever for deltas that will never arrive. ` +
        `Send true or false explicitly.`,
      'invalidEvent',
    );
  }
  if (appliedThrough === 0 && text.length > 0) {
    throw new LedgerError(
      `The snapshot entry for item ${JSON.stringify(itemId)} carries ${text.length} characters of text but ` +
        `declares appliedThrough 0, which says no delta has been folded into it. Those two statements cannot ` +
        `both be true, and believing the watermark would make the ledger re-apply every delta for this item on ` +
        `top of text that already contains them. Set appliedThrough to the itemSeq of the last delta included ` +
        `in the text.`,
      'snapshotDiverged',
    );
  }
  return { itemId, ordinal, text, appliedThrough, done };
}

/**
 * Checks one event off the wire and returns it in its narrowed form.
 *
 * Called on every event by the ledger itself, so callers do not need to run
 * it, but it is exported because rejecting a malformed event at the socket
 * boundary gives a better stack trace than rejecting it three items later.
 */
export function validateEvent(raw: unknown): SessionEvent {
  if (!isPlainObject(raw)) {
    throw new LedgerError(
      `A session event must be an object, but it was ${describe(raw)}. Events arriving as parsed JSON are not ` +
        `type checked by the compiler, so this is checked at runtime. Confirm that the socket frame was parsed ` +
        `before it was handed to the ledger, and that an empty keepalive frame is not being forwarded as an event.`,
      'invalidEvent',
    );
  }
  const kind = raw['kind'];
  if (typeof kind !== 'string' || !KINDS.includes(kind)) {
    throw new LedgerError(
      `A session event must have a "kind" of ${KINDS.map((k) => JSON.stringify(k)).join(', ')}, but it was ` +
        `${describe(kind)}. The ledger applies a different idempotency rule to each kind, so it cannot fall back ` +
        `to a generic handler for one it does not recognise. Filter unknown event kinds out at the socket, or ` +
        `map them onto one of the four kinds above before applying them.`,
      'invalidEvent',
    );
  }
  const where = `an event of kind ${JSON.stringify(kind)}`;
  const eventId = requireString(raw['eventId'], 'eventId', where);
  const serverTime = readServerTime(raw, where);

  if (kind === 'snapshot') {
    const items = raw['items'];
    if (!Array.isArray(items)) {
      throw new LedgerError(
        `A snapshot event must carry an "items" array, but it was ${describe(items)}. A snapshot describes the ` +
          `whole session as of the cut, including items this client may never have seen, so an absent list ` +
          `cannot be read as "nothing changed". Send an empty array for a session with no items yet.`,
        'invalidEvent',
      );
    }
    const parsed = items.map((item, index) => validateSnapshotItem(item, index));
    const event: StateSnapshot = { kind: 'snapshot', eventId, items: parsed };
    if (serverTime !== undefined) event.serverTime = serverTime;
    return event;
  }

  const itemId = requireString(raw['itemId'], 'itemId', where);
  const scoped = `${where} for item ${JSON.stringify(itemId)}`;

  if (kind === 'item.started') {
    const ordinal = requireInteger(raw['ordinal'], 'ordinal', scoped, 0);
    const event: ItemStarted = { kind: 'item.started', eventId, itemId, ordinal };
    if (serverTime !== undefined) event.serverTime = serverTime;
    return event;
  }

  if (kind === 'item.done') {
    const finalSeq = requireInteger(raw['finalSeq'], 'finalSeq', scoped, 0);
    const event: ItemDone = { kind: 'item.done', eventId, itemId, finalSeq };
    if (serverTime !== undefined) event.serverTime = serverTime;
    return event;
  }

  const itemSeq = requireInteger(raw['itemSeq'], 'itemSeq', scoped, 1);
  const text = raw['text'];
  if (typeof text !== 'string') {
    throw new LedgerError(
      `The field "text" on ${scoped} must be a string, but it was ${describe(text)}. An empty string is a valid ` +
        `delta and consumes its itemSeq like any other, so a delta with nothing to say must still send "". ` +
        `Treating a missing text as empty would let a truncated frame advance the watermark past content that ` +
        `was never delivered.`,
      'invalidEvent',
    );
  }
  const event: ItemDelta = { kind: 'item.delta', eventId, itemId, itemSeq, text };
  if (serverTime !== undefined) event.serverTime = serverTime;
  return event;
}
