/**
 * stream-resume-ledger : apply realtime session events idempotently across
 * reconnects, snapshots, and delta replay.
 *
 * THE BUG THIS EXISTS TO PREVENT
 *
 * The obvious client keeps a Set of event ids and an accumulator string. On
 * each delta it checks the id, appends the text, and moves on. That is
 * correct for a session that never drops its socket, and it is wrong the
 * first time one does.
 *
 * On reconnect the server sends a snapshot of the session state and then
 * replays the events the client missed. The snapshot is cut at some instant,
 * and the deltas emitted between the client's last acknowledged event and
 * that instant are already folded into the snapshot's text. Replay then
 * re-emits those same deltas, because the server is resuming from the
 * client's acknowledgement, not from the snapshot. Their event ids are ids
 * the client has never seen, so the id Set lets every one of them through,
 * and the accumulator appends text that is already sitting in the middle of
 * the string it just adopted. The result is a message with a word or a
 * clause repeated somewhere in the middle. Nothing errors. No schema is
 * violated. The session simply reads slightly wrong.
 *
 * WHY THE USUAL PATCHES DO NOT WORK
 *
 * Sorting by server timestamp does not rescue it. Concurrent items tie at
 * millisecond resolution, so the sort is not even a total order, and the
 * comparison has no way to break the tie correctly. Worse, arrival order and
 * timestamp order genuinely disagree with per item order: an item.done can
 * legitimately reach the client after the first delta of the next item, and
 * both orderings are correct views of a session where items overlap. There
 * is no global sequence that a client can reconstruct from what it observes.
 *
 * Checking whether the incoming text is already a suffix of the accumulator
 * does not work either. Real deltas repeat themselves constantly. The word
 * "the" arrives hundreds of times, and a legitimate stutter in the model's
 * output ("very, very") is indistinguishable from a duplicate delivery.
 *
 * WHAT THIS MODULE DOES INSTEAD
 *
 * Ordering is per item and explicit. Every delta carries an itemSeq that is
 * contiguous within its item, and every snapshot item declares the itemSeq it
 * was cut at. Application is then a watermark comparison rather than a
 * membership test: a delta whose itemSeq is at or below the item's watermark
 * is already inside the text, whatever its event id says, and is dropped. A
 * delta exactly one past the watermark is appended. A delta further ahead is
 * held, because the one in between is still in flight and appending out of
 * order would splice a clause into the wrong place.
 *
 * The parts a stream can get wrong without contradicting itself are handled.
 * The parts where it does contradict itself are refused, because a ledger
 * that guesses produces text that reads fine and is not what the server sent.
 */

import { LedgerError, excerpt, firstDifference, formatSeqList } from './errors.js';
import {
  validateEvent,
  type ItemDelta,
  type ItemDone,
  type ItemStarted,
  type SessionEvent,
  type StateSnapshot,
} from './events.js';

export interface LedgerOptions {
  /**
   * How many recent delta boundaries to remember per item, for verifying
   * re-delivered deltas against the text already applied.
   *
   * Bounded because a long session produces an unbounded number of deltas and
   * this is a diagnostic, not the correctness mechanism: correctness comes
   * from the watermark, which costs one integer per item. Re-deliveries older
   * than the window are still dropped, just without the content check.
   */
  replayVerifyWindow?: number;
  /**
   * How many deltas may stack up behind a single unfilled gap before the
   * ledger gives up on that item.
   *
   * A gap that never fills means the missing delta was lost rather than
   * delayed, and buffering forever turns a dropped frame into unbounded
   * memory growth on a process that will never produce output anyway.
   */
  maxPendingPerItem?: number;
  /**
   * How many event ids to remember for the exact re-delivery fast path.
   *
   * Safe to bound, and this is worth being explicit about: the id set is an
   * optimisation, not the thing that makes replay idempotent. An id that ages
   * out of the set is still suppressed by the watermark. A client that kept
   * every id forever would be no more correct, only larger.
   */
  eventIdMemory?: number;
}

export interface ItemView {
  itemId: string;
  ordinal: number;
  text: string;
  /** Highest contiguous itemSeq folded into `text`. */
  appliedThrough: number;
  /** True once item.done has arrived, or a snapshot reported the item done. */
  done: boolean;
  /** The last itemSeq this item will ever have, when it is known. */
  finalSeq: number | null;
  /** True when the item is done and no delta is missing. */
  complete: boolean;
  /** Count of deltas held back waiting for an earlier one. */
  buffered: number;
}

export interface Gap {
  itemId: string;
  /** The itemSeq the ledger is waiting for before it can append again. */
  waitingFor: number;
  /** Highest itemSeq currently buffered ahead of the gap, or null. */
  bufferedThrough: number | null;
  /** The item's declared final seq, when item.done has already arrived. */
  finalSeq: number | null;
}

export interface Rendered {
  text: string;
  /** True when no item is waiting on a missing delta. */
  settled: boolean;
  gaps: Gap[];
}

export interface ResumeToken {
  /** The last event id the ledger accepted, for servers that resume by id. */
  lastEventId: string | null;
  /**
   * Per item watermarks.
   *
   * This is what a server should resume from. A single global cursor cannot
   * express "I have item A through 40 and item B through 3", which is the
   * normal state of a session with two items in flight.
   */
  items: Array<{ itemId: string; appliedThrough: number; done: boolean }>;
}

export interface LedgerStats {
  eventsSeen: number;
  /** Events suppressed by the event id fast path. */
  duplicateEventIds: number;
  deltasApplied: number;
  /**
   * Deltas dropped because the watermark showed their text was already
   * present. This is the count of duplications an id based client would have
   * written into the middle of its items.
   */
  deltasAlreadyContained: number;
  /** Deltas held back because an earlier delta had not arrived yet. */
  deltasBuffered: number;
  /** Re-deliveries too old to verify against remembered delta boundaries. */
  deltasUnverified: number;
  snapshotsApplied: number;
  /**
   * Times an event's server timestamp went backwards relative to an event
   * that preceded it in sequence order. Not an error, and not corrected:
   * evidence that timestamp ordering would have been wrong here.
   */
  timestampInversions: number;
}

export type ApplyOutcome =
  | { status: 'itemStarted'; itemId: string }
  | { status: 'applied'; itemId: string; appliedSeqs: number[] }
  | { status: 'buffered'; itemId: string; itemSeq: number; waitingFor: number }
  | { status: 'alreadyContained'; itemId: string; itemSeq: number }
  | { status: 'duplicateEvent'; eventId: string }
  | { status: 'itemDone'; itemId: string; complete: boolean }
  | { status: 'snapshotMerged'; adopted: string[]; droppedDeltas: number; appliedSeqs: number };

interface Span {
  start: number;
  end: number;
}

interface ItemRecord {
  itemId: string;
  ordinal: number;
  text: string;
  appliedThrough: number;
  done: boolean;
  finalSeq: number | null;
  /** itemSeq to text, for deltas that arrived ahead of their predecessor. */
  pending: Map<number, string>;
  /** itemSeq to its byte range inside `text`, windowed. */
  spans: Map<number, Span>;
  /** Highest serverTime observed on an applied delta, for inversion counting. */
  lastServerTime: number | null;
}

const DEFAULTS = {
  replayVerifyWindow: 256,
  maxPendingPerItem: 128,
  eventIdMemory: 4096,
} as const;

function requirePositiveInteger(value: number | undefined, name: string, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value < 1) {
    throw new LedgerError(
      `The option "${name}" must be an integer of at least 1, but it was ${String(value)}. Every one of these ` +
        `options bounds a buffer that would otherwise grow with the length of the session, and a value of zero ` +
        `or less would either disable the buffer entirely or make its size comparison meaningless. Pass a ` +
        `positive whole number, or omit the option to use the default of ${fallback}.`,
      'badConfig',
    );
  }
  return value;
}

export class StreamResumeLedger {
  private readonly items = new Map<string, ItemRecord>();
  private readonly ordinals = new Map<number, string>();
  private readonly seenEventIds = new Set<string>();
  private readonly replayVerifyWindow: number;
  private readonly maxPendingPerItem: number;
  private readonly eventIdMemory: number;
  private lastEventId: string | null = null;
  private counters: LedgerStats = {
    eventsSeen: 0,
    duplicateEventIds: 0,
    deltasApplied: 0,
    deltasAlreadyContained: 0,
    deltasBuffered: 0,
    deltasUnverified: 0,
    snapshotsApplied: 0,
    timestampInversions: 0,
  };

  constructor(options: LedgerOptions = {}) {
    this.replayVerifyWindow = requirePositiveInteger(
      options.replayVerifyWindow,
      'replayVerifyWindow',
      DEFAULTS.replayVerifyWindow,
    );
    this.maxPendingPerItem = requirePositiveInteger(
      options.maxPendingPerItem,
      'maxPendingPerItem',
      DEFAULTS.maxPendingPerItem,
    );
    this.eventIdMemory = requirePositiveInteger(options.eventIdMemory, 'eventIdMemory', DEFAULTS.eventIdMemory);
  }

  apply(event: SessionEvent): ApplyOutcome {
    const checked = validateEvent(event);
    this.counters.eventsSeen += 1;

    // The id set short circuits an exact re-delivery of a frame the socket
    // sent twice. It is deliberately not load bearing: the snapshot case
    // delivers deltas with ids this client has never seen, so anything that
    // gets past this check still has to survive the watermark below.
    if (this.seenEventIds.has(checked.eventId)) {
      this.counters.duplicateEventIds += 1;
      return { status: 'duplicateEvent', eventId: checked.eventId };
    }
    this.rememberEventId(checked.eventId);
    this.lastEventId = checked.eventId;

    switch (checked.kind) {
      case 'item.started':
        return this.applyStarted(checked);
      case 'item.delta':
        return this.applyDelta(checked);
      case 'item.done':
        return this.applyDone(checked);
      case 'snapshot':
        return this.applySnapshot(checked);
    }
  }

  applyAll(events: Iterable<SessionEvent>): ApplyOutcome[] {
    const outcomes: ApplyOutcome[] = [];
    for (const event of events) outcomes.push(this.apply(event));
    return outcomes;
  }

  private rememberEventId(eventId: string): void {
    this.seenEventIds.add(eventId);
    if (this.seenEventIds.size > this.eventIdMemory) {
      // Sets iterate in insertion order, so the first key is the oldest id.
      const oldest = this.seenEventIds.values().next();
      if (!oldest.done) this.seenEventIds.delete(oldest.value);
    }
  }

  private applyStarted(event: ItemStarted): ApplyOutcome {
    const existing = this.items.get(event.itemId);
    if (existing) {
      if (existing.ordinal !== event.ordinal) {
        throw new LedgerError(
          `Item ${JSON.stringify(event.itemId)} was already placed at ordinal ${existing.ordinal} and an ` +
            `item.started event now places it at ordinal ${event.ordinal}. An item's position is fixed when it ` +
            `is created because the rendered session is assembled by sorting on it, and accepting the new value ` +
            `would move text that has already been shown to the reader. If the server intends to reorder items ` +
            `mid session, that has to be a distinct event kind with its own semantics rather than a second ` +
            `item.started.`,
          'ordinalConflict',
        );
      }
      return { status: 'itemStarted', itemId: event.itemId };
    }
    this.createItem(event.itemId, event.ordinal);
    return { status: 'itemStarted', itemId: event.itemId };
  }

  private createItem(itemId: string, ordinal: number): ItemRecord {
    const holder = this.ordinals.get(ordinal);
    if (holder !== undefined && holder !== itemId) {
      throw new LedgerError(
        `Item ${JSON.stringify(itemId)} claims ordinal ${ordinal}, which item ${JSON.stringify(holder)} already ` +
          `holds. Ordinals are the only ordering this ledger trusts between items, since arrival order and ` +
          `server timestamps both disagree with true session order when items overlap. Two items at the same ` +
          `ordinal would leave the concatenation of the session dependent on insertion order, so it is refused. ` +
          `Assign each item a distinct ordinal on the server.`,
        'ordinalConflict',
      );
    }
    const record: ItemRecord = {
      itemId,
      ordinal,
      text: '',
      appliedThrough: 0,
      done: false,
      finalSeq: null,
      pending: new Map(),
      spans: new Map(),
      lastServerTime: null,
    };
    this.items.set(itemId, record);
    this.ordinals.set(ordinal, itemId);
    return record;
  }

  private requireItem(itemId: string, context: string): ItemRecord {
    const record = this.items.get(itemId);
    if (!record) {
      throw new LedgerError(
        `${context} refers to item ${JSON.stringify(itemId)}, which this ledger has never seen an item.started ` +
          `event or a snapshot entry for, so the item's position in the session is unknown and its text cannot ` +
          `be placed. Deltas do not carry an ordinal, and inventing one would put this text before or after ` +
          `content it does not belong next to once the real item.started arrives. Send item.started before the ` +
          `first delta of an item, or send a snapshot that lists the item and then replay.`,
        'unknownItem',
      );
    }
    return record;
  }

  private noteTimestamp(record: ItemRecord, serverTime: number | undefined): void {
    if (serverTime === undefined) return;
    if (record.lastServerTime !== null && serverTime < record.lastServerTime) {
      // Recorded rather than corrected. A later sequence with an earlier
      // timestamp is exactly the case that breaks timestamp sorting, and the
      // useful thing to do with it is prove it happened.
      this.counters.timestampInversions += 1;
    }
    record.lastServerTime = Math.max(record.lastServerTime ?? serverTime, serverTime);
  }

  private applyDelta(event: ItemDelta): ApplyOutcome {
    const record = this.requireItem(
      event.itemId,
      `A delta at itemSeq ${event.itemSeq} (event ${JSON.stringify(event.eventId)})`,
    );

    if (event.itemSeq <= record.appliedThrough) {
      this.verifyReplay(record, event);
      this.counters.deltasAlreadyContained += 1;
      return { status: 'alreadyContained', itemId: record.itemId, itemSeq: event.itemSeq };
    }

    if (record.finalSeq !== null && event.itemSeq > record.finalSeq) {
      throw new LedgerError(
        `Item ${JSON.stringify(record.itemId)} was declared finished at itemSeq ${record.finalSeq}, and a delta ` +
          `at itemSeq ${event.itemSeq} arrived afterwards (event ${JSON.stringify(event.eventId)}). One of the ` +
          `two is wrong and the ledger cannot tell which: appending the delta would extend an item the reader ` +
          `has already been shown as complete, and discarding it would drop text the server generated. This ` +
          `usually means item.done was emitted with a stale sequence counter, or that two sessions are writing ` +
          `to the same item id.`,
        'postFinalDelta',
      );
    }

    if (event.itemSeq > record.appliedThrough + 1) {
      const held = record.pending.get(event.itemSeq);
      if (held !== undefined) {
        if (held !== event.text) {
          throw new LedgerError(
            `Item ${JSON.stringify(record.itemId)} received two different texts for itemSeq ${event.itemSeq}, ` +
              `first ${JSON.stringify(held)} and now ${JSON.stringify(event.text)}. A sequence number identifies ` +
              `one delta, so the server has either reused a number or re-generated the content, and there is no ` +
              `rule that picks the right one. Make itemSeq a strictly increasing counter that is never reset ` +
              `within an item.`,
            'conflictingDelta',
          );
        }
        this.counters.deltasAlreadyContained += 1;
        return { status: 'alreadyContained', itemId: record.itemId, itemSeq: event.itemSeq };
      }
      if (record.pending.size >= this.maxPendingPerItem) {
        throw new LedgerError(
          `Item ${JSON.stringify(record.itemId)} is waiting for itemSeq ${record.appliedThrough + 1} and has ` +
            `already buffered ${record.pending.size} later deltas, which is the configured maxPendingPerItem. A ` +
            `gap that wide is a lost delta rather than a delayed one, and continuing to buffer would grow ` +
            `without bound on a session that can never produce complete text anyway. Reconnect and ask the ` +
            `server for a snapshot, or raise maxPendingPerItem if this stream really does reorder that deeply.`,
          'pendingOverflow',
        );
      }
      record.pending.set(event.itemSeq, event.text);
      this.counters.deltasBuffered += 1;
      return {
        status: 'buffered',
        itemId: record.itemId,
        itemSeq: event.itemSeq,
        waitingFor: record.appliedThrough + 1,
      };
    }

    this.noteTimestamp(record, event.serverTime);
    const appliedSeqs = [this.appendDelta(record, event.itemSeq, event.text)];
    appliedSeqs.push(...this.drainPending(record));
    return { status: 'applied', itemId: record.itemId, appliedSeqs };
  }

  private appendDelta(record: ItemRecord, itemSeq: number, text: string): number {
    const start = record.text.length;
    record.text += text;
    record.spans.set(itemSeq, { start, end: record.text.length });
    record.appliedThrough = itemSeq;
    this.counters.deltasApplied += 1;
    while (record.spans.size > this.replayVerifyWindow) {
      const oldest = record.spans.keys().next();
      if (oldest.done) break;
      record.spans.delete(oldest.value);
    }
    return itemSeq;
  }

  private drainPending(record: ItemRecord): number[] {
    const drained: number[] = [];
    for (;;) {
      const next = record.appliedThrough + 1;
      const text = record.pending.get(next);
      if (text === undefined) break;
      record.pending.delete(next);
      drained.push(this.appendDelta(record, next, text));
    }
    return drained;
  }

  /**
   * Compares a re-delivered delta against the text already applied.
   *
   * Only possible while the delta's boundaries are still remembered. Outside
   * that window, and for any seq covered by a snapshot rather than by a delta
   * this ledger applied itself, the boundaries are unknown and the delta is
   * dropped on the watermark alone.
   */
  private verifyReplay(record: ItemRecord, event: ItemDelta): void {
    const span = record.spans.get(event.itemSeq);
    if (!span) {
      this.counters.deltasUnverified += 1;
      return;
    }
    const applied = record.text.slice(span.start, span.end);
    if (applied !== event.text) {
      throw new LedgerError(
        `Item ${JSON.stringify(record.itemId)} already contains ${JSON.stringify(applied)} at itemSeq ` +
          `${event.itemSeq}, and a replay of that same itemSeq now carries ${JSON.stringify(event.text)} ` +
          `(event ${JSON.stringify(event.eventId)}). Replay is supposed to be a repeat of what the server ` +
          `already sent, so a different payload under the same sequence number means the server rebuilt the ` +
          `item rather than resumed it. The ledger will not silently keep one version, because the two differ ` +
          `in the middle of text the reader may already have seen. Restart the session or fix the resume path ` +
          `so that replay reads from the same event log the original stream did.`,
        'conflictingDelta',
      );
    }
  }

  private applyDone(event: ItemDone): ApplyOutcome {
    const record = this.requireItem(event.itemId, `An item.done event (${JSON.stringify(event.eventId)})`);

    if (record.finalSeq !== null && record.finalSeq !== event.finalSeq) {
      throw new LedgerError(
        `Item ${JSON.stringify(record.itemId)} was already declared finished at itemSeq ${record.finalSeq} and a ` +
          `second item.done now declares it finished at itemSeq ${event.finalSeq}. Completion is not something ` +
          `an item can do twice with different answers, and the ledger uses the final seq to decide whether the ` +
          `item is still missing text, so accepting the second value would either hide a real gap or invent one. ` +
          `Emit item.done once per item.`,
        'conflictingDone',
      );
    }

    if (event.finalSeq < record.appliedThrough) {
      throw new LedgerError(
        `Item ${JSON.stringify(record.itemId)} is declared finished at itemSeq ${event.finalSeq}, but this ledger ` +
          `has already applied text through itemSeq ${record.appliedThrough}. The item therefore contains ` +
          `content the server says it never produced. Truncating back to the declared final seq would delete ` +
          `text the reader has seen, and keeping it would leave the ledger disagreeing with the server about ` +
          `what the item says, so neither is done automatically. Check that finalSeq is read from the same ` +
          `counter that stamps itemSeq on deltas.`,
        'finalSeqBehind',
      );
    }

    const ahead = [...record.pending.keys()].filter((seq) => seq > event.finalSeq);
    if (ahead.length > 0) {
      throw new LedgerError(
        `Item ${JSON.stringify(record.itemId)} is declared finished at itemSeq ${event.finalSeq}, but deltas at ` +
          `itemSeq ${formatSeqList(ahead)} are already buffered beyond that point. Those deltas were delivered ` +
          `by the same server that now says they do not exist. The ledger will not discard delivered text on ` +
          `the strength of a counter that contradicts it. Check for a stale finalSeq or for two writers sharing ` +
          `an item id.`,
        'postFinalDelta',
      );
    }

    this.noteTimestamp(record, event.serverTime);
    record.done = true;
    record.finalSeq = event.finalSeq;
    return { status: 'itemDone', itemId: record.itemId, complete: this.isComplete(record) };
  }

  /**
   * Merges the server's view of the session into this one.
   *
   * The merge is a watermark comparison per item, not a replacement. A
   * snapshot can be older than what the client already holds, because it is
   * cut on the server at a moment that has no fixed relationship to the last
   * event the client received, so overwriting unconditionally would roll a
   * finished item backwards.
   */
  private applySnapshot(event: StateSnapshot): ApplyOutcome {
    const listed = new Set<string>();
    for (const item of event.items) {
      if (listed.has(item.itemId)) {
        throw new LedgerError(
          `The snapshot lists item ${JSON.stringify(item.itemId)} more than once. Two entries for one item give ` +
            `two answers for its text and its watermark, and the later entry is not necessarily the newer one, ` +
            `so there is no safe rule for choosing. Emit one entry per item.`,
          'invalidEvent',
        );
      }
      listed.add(item.itemId);
    }

    for (const known of this.items.values()) {
      if (!listed.has(known.itemId)) {
        throw new LedgerError(
          `The snapshot does not list item ${JSON.stringify(known.itemId)}, which this ledger already holds with ` +
            `${known.text.length} characters of text through itemSeq ${known.appliedThrough}. A snapshot is read ` +
            `as the complete state of the session at the cut, so an omission is either a truncated snapshot or a ` +
            `snapshot from a different session, and both would leave the ledger unable to tell whether the item ` +
            `still exists. Include every item in the snapshot, even finished ones.`,
          'snapshotIncomplete',
        );
      }
    }

    const adopted: string[] = [];
    let droppedDeltas = 0;
    let appliedSeqs = 0;

    for (const item of event.items) {
      let record = this.items.get(item.itemId);
      if (!record) {
        record = this.createItem(item.itemId, item.ordinal);
        adopted.push(item.itemId);
      } else if (record.ordinal !== item.ordinal) {
        throw new LedgerError(
          `The snapshot places item ${JSON.stringify(item.itemId)} at ordinal ${item.ordinal}, but this ledger ` +
            `already placed it at ordinal ${record.ordinal}. Item positions are fixed at creation, so a snapshot ` +
            `that moves one is describing a session this client did not observe. Refusing here rather than ` +
            `re-sorting, because re-sorting would move text the reader has already seen.`,
          'ordinalConflict',
        );
      }

      this.mergeSnapshotItem(record, item, event.eventId);

      // A snapshot advancing the watermark retires any buffered delta it now
      // covers. This is the exact case an id based client gets wrong: those
      // deltas have unseen event ids and text that is already in the snapshot.
      for (const seq of [...record.pending.keys()]) {
        if (seq <= record.appliedThrough) {
          record.pending.delete(seq);
          droppedDeltas += 1;
          this.counters.deltasAlreadyContained += 1;
        }
      }
      appliedSeqs += this.drainPending(record).length;
    }

    this.counters.snapshotsApplied += 1;
    return { status: 'snapshotMerged', adopted, droppedDeltas, appliedSeqs };
  }

  private mergeSnapshotItem(
    record: ItemRecord,
    item: { itemId: string; text: string; appliedThrough: number; done: boolean },
    eventId: string,
  ): void {
    if (item.appliedThrough >= record.appliedThrough) {
      // The snapshot is at least as far along, so it must contain everything
      // this ledger applied. If it does not, the server rewrote history and
      // the reader has already seen the older version.
      if (!item.text.startsWith(record.text)) {
        const at = firstDifference(record.text, item.text);
        throw new LedgerError(
          `The snapshot (event ${JSON.stringify(eventId)}) for item ${JSON.stringify(record.itemId)} does not ` +
            `extend the text this ledger already applied. They first differ at character ${at}, where the ` +
            `ledger has ${JSON.stringify(excerpt(record.text, at))} and the snapshot has ` +
            `${JSON.stringify(excerpt(item.text, at))}. A snapshot at itemSeq ${item.appliedThrough} is supposed ` +
            `to contain every delta through that point, including the ${record.appliedThrough} this client ` +
            `applied, so one of the two is not built from the session's event log. Common causes are a delta ` +
            `applied twice before the reconnect, or a snapshot cut from a replica that had not caught up.`,
          'snapshotDiverged',
        );
      }
      record.text = item.text;
      record.appliedThrough = item.appliedThrough;
    } else {
      // The snapshot is behind. Its text must be a prefix of what this ledger
      // holds, and the ledger keeps its own longer version: rolling back would
      // un-render text and the next replay would append it a second time.
      if (!record.text.startsWith(item.text)) {
        const at = firstDifference(record.text, item.text);
        throw new LedgerError(
          `The snapshot (event ${JSON.stringify(eventId)}) for item ${JSON.stringify(record.itemId)} is behind ` +
            `this ledger, at itemSeq ${item.appliedThrough} against ${record.appliedThrough}, but its text is ` +
            `not a prefix of the text already applied. They first differ at character ${at}, where the ledger ` +
            `has ${JSON.stringify(excerpt(record.text, at))} and the snapshot has ` +
            `${JSON.stringify(excerpt(item.text, at))}. An older snapshot of the same item can only be shorter, ` +
            `never different, so this is a genuine disagreement about what the item says and the ledger will ` +
            `not pick a winner.`,
          'snapshotDiverged',
        );
      }
    }

    if (record.finalSeq !== null && item.appliedThrough > record.finalSeq) {
      throw new LedgerError(
        `Item ${JSON.stringify(record.itemId)} was declared finished at itemSeq ${record.finalSeq}, but the ` +
          `snapshot (event ${JSON.stringify(eventId)}) contains it through itemSeq ${item.appliedThrough}. The ` +
          `server produced text after telling the client the item was complete, so the completion signal and the ` +
          `snapshot cannot both be describing the same item.`,
        'postFinalDelta',
      );
    }

    if (item.done) {
      // Completion is monotonic, so a snapshot that reports an item done is
      // believed even when the item.done event itself never arrived. The
      // reverse is not true: a snapshot cut before completion says nothing.
      if (record.finalSeq !== null && record.finalSeq !== item.appliedThrough) {
        throw new LedgerError(
          `Item ${JSON.stringify(record.itemId)} was declared finished at itemSeq ${record.finalSeq}, and the ` +
            `snapshot (event ${JSON.stringify(eventId)}) reports it finished at itemSeq ${item.appliedThrough}. ` +
            `A finished item has exactly one last delta, so these two statements describe different items. ` +
            `Check that the snapshot's appliedThrough for a finished item equals the finalSeq that item.done ` +
            `carried.`,
          'conflictingDone',
        );
      }
      record.done = true;
      record.finalSeq = item.appliedThrough;
    }
  }

  private isComplete(record: ItemRecord): boolean {
    if (!record.done || record.finalSeq === null) return false;
    return record.appliedThrough === record.finalSeq && record.pending.size === 0;
  }

  private gapFor(record: ItemRecord): Gap | null {
    const missingTail = record.finalSeq !== null && record.appliedThrough < record.finalSeq;
    if (record.pending.size === 0 && !missingTail) return null;
    const buffered = [...record.pending.keys()];
    return {
      itemId: record.itemId,
      waitingFor: record.appliedThrough + 1,
      bufferedThrough: buffered.length > 0 ? Math.max(...buffered) : null,
      finalSeq: record.finalSeq,
    };
  }

  private ordered(): ItemRecord[] {
    return [...this.items.values()].sort((a, b) => a.ordinal - b.ordinal);
  }

  private toView(record: ItemRecord): ItemView {
    return {
      itemId: record.itemId,
      ordinal: record.ordinal,
      text: record.text,
      appliedThrough: record.appliedThrough,
      done: record.done,
      finalSeq: record.finalSeq,
      complete: this.isComplete(record),
      buffered: record.pending.size,
    };
  }

  /** Every item in session order. */
  view(): ItemView[] {
    return this.ordered().map((record) => this.toView(record));
  }

  item(itemId: string): ItemView {
    return this.toView(this.requireItem(itemId, 'A lookup by item id'));
  }

  gaps(): Gap[] {
    const found: Gap[] = [];
    for (const record of this.ordered()) {
      const gap = this.gapFor(record);
      if (gap) found.push(gap);
    }
    return found;
  }

  /**
   * The session so far, plus whether it can be trusted as continuous.
   *
   * The text is always the contiguous prefix of each item, never a
   * concatenation across a gap. Splicing over a hole produces a sentence that
   * reads perfectly and is not what the model said, which is the same failure
   * mode as the duplicate this module exists to prevent.
   */
  render(): Rendered {
    const gaps = this.gaps();
    return {
      text: this.ordered()
        .map((record) => record.text)
        .join(''),
      settled: gaps.length === 0,
      gaps,
    };
  }

  /**
   * What the server needs in order to resume this client exactly.
   *
   * Per item, because a session with two items in flight has two independent
   * positions and a single cursor cannot express both.
   */
  resume(): ResumeToken {
    return {
      lastEventId: this.lastEventId,
      items: this.ordered().map((record) => ({
        itemId: record.itemId,
        appliedThrough: record.appliedThrough,
        done: record.done,
      })),
    };
  }

  stats(): LedgerStats {
    return { ...this.counters };
  }

  /**
   * The finished session, or an error naming exactly what is missing.
   *
   * Returning best effort text here would defeat the point: a caller asking
   * for the final transcript is about to store it or show it, and a hole in
   * it is invisible at that stage.
   */
  finalText(): string {
    const unfinished = this.ordered().filter((record) => !this.isComplete(record));
    if (unfinished.length > 0) {
      const detail = unfinished
        .map((record) => {
          if (!record.done) {
            return `${JSON.stringify(record.itemId)} has no item.done and stands at itemSeq ${record.appliedThrough}`;
          }
          const missing: number[] = [];
          for (let seq = record.appliedThrough + 1; seq <= (record.finalSeq ?? 0); seq += 1) {
            if (!record.pending.has(seq)) missing.push(seq);
          }
          return (
            `${JSON.stringify(record.itemId)} is done at itemSeq ${record.finalSeq} but is missing itemSeq ` +
            `${formatSeqList(missing)} with ${record.pending.size} later deltas buffered`
          );
        })
        .join('; ');
      throw new LedgerError(
        `The session is not complete, so there is no final text to return: ${detail}. Every one of these gaps ` +
          `would be invisible in the concatenated output, which is why this refuses instead of returning what it ` +
          `has. Call render() for the partial text and gaps(), or reconnect and replay from resume() to fill the ` +
          `missing sequences.`,
        'incompleteSession',
      );
    }
    return this.render().text;
  }
}
