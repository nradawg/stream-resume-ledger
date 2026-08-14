import { describe, expect, it } from 'vitest';
import {
  LedgerError,
  StreamResumeLedger,
  validateEvent,
  type ItemDelta,
  type ItemDone,
  type ItemStarted,
  type SessionEvent,
  type SnapshotItem,
  type StateSnapshot,
} from '../src/index.js';

let ids = 0;
const nextId = (): string => `evt_${(ids += 1)}`;

function started(itemId: string, ordinal: number, extra: Partial<ItemStarted> = {}): ItemStarted {
  return { kind: 'item.started', eventId: nextId(), itemId, ordinal, ...extra };
}

function delta(itemId: string, itemSeq: number, text: string, extra: Partial<ItemDelta> = {}): ItemDelta {
  return { kind: 'item.delta', eventId: nextId(), itemId, itemSeq, text, ...extra };
}

function done(itemId: string, finalSeq: number, extra: Partial<ItemDone> = {}): ItemDone {
  return { kind: 'item.done', eventId: nextId(), itemId, finalSeq, ...extra };
}

function snapshot(items: SnapshotItem[], extra: Partial<StateSnapshot> = {}): StateSnapshot {
  return { kind: 'snapshot', eventId: nextId(), items, ...extra };
}

function snapItem(
  itemId: string,
  ordinal: number,
  text: string,
  appliedThrough: number,
  isDone = false,
): SnapshotItem {
  return { itemId, ordinal, text, appliedThrough, done: isDone };
}

/**
 * The implementation this library exists to replace: dedupe by event id,
 * append in arrival order, adopt snapshot text wholesale.
 */
class NaiveClient {
  private readonly seen = new Set<string>();
  private readonly text = new Map<string, string>();

  apply(event: SessionEvent): void {
    if (this.seen.has(event.eventId)) return;
    this.seen.add(event.eventId);
    if (event.kind === 'snapshot') {
      for (const item of event.items) this.text.set(item.itemId, item.text);
    } else if (event.kind === 'item.started') {
      if (!this.text.has(event.itemId)) this.text.set(event.itemId, '');
    } else if (event.kind === 'item.delta') {
      this.text.set(event.itemId, (this.text.get(event.itemId) ?? '') + event.text);
    }
  }

  render(): string {
    return [...this.text.values()].join('');
  }
}

/** The other common patch: sort everything by server timestamp, then append. */
class TimestampSortingClient {
  private readonly events: ItemDelta[] = [];

  apply(event: SessionEvent): void {
    if (event.kind === 'item.delta') this.events.push(event);
  }

  render(): string {
    return [...this.events]
      .sort((a, b) => (a.serverTime ?? 0) - (b.serverTime ?? 0))
      .map((event) => event.text)
      .join('');
  }
}

function expectLedgerError(fn: () => unknown, code: string): LedgerError {
  let caught: unknown;
  try {
    fn();
  } catch (error) {
    caught = error;
  }
  expect(caught).toBeInstanceOf(LedgerError);
  const error = caught as LedgerError;
  expect(error.code).toBe(code);
  return error;
}

describe('event validation', () => {
  it('rejects a non object event', () => {
    const error = expectLedgerError(() => validateEvent('item.delta'), 'invalidEvent');
    expect(error.message).toContain('must be an object');
  });

  it('rejects an unrecognised kind', () => {
    const error = expectLedgerError(
      () => validateEvent({ kind: 'item.deleted', eventId: 'a', itemId: 'x' }),
      'invalidEvent',
    );
    expect(error.message).toContain('item.delta');
  });

  it('rejects an empty event id', () => {
    expectLedgerError(() => validateEvent({ kind: 'item.started', eventId: '', itemId: 'x', ordinal: 0 }), 'invalidEvent');
  });

  it('rejects a fractional itemSeq', () => {
    const error = expectLedgerError(
      () => validateEvent({ kind: 'item.delta', eventId: 'a', itemId: 'x', itemSeq: 1.5, text: 'hi' }),
      'invalidEvent',
    );
    expect(error.message).toContain('integer');
  });

  it('rejects itemSeq zero, because sequences start at one', () => {
    expectLedgerError(
      () => validateEvent({ kind: 'item.delta', eventId: 'a', itemId: 'x', itemSeq: 0, text: 'hi' }),
      'invalidEvent',
    );
  });

  it('rejects a NaN itemSeq rather than letting every comparison fail', () => {
    expectLedgerError(
      () => validateEvent({ kind: 'item.delta', eventId: 'a', itemId: 'x', itemSeq: Number.NaN, text: 'hi' }),
      'invalidEvent',
    );
  });

  it('rejects a delta with no text field', () => {
    const error = expectLedgerError(
      () => validateEvent({ kind: 'item.delta', eventId: 'a', itemId: 'x', itemSeq: 1 }),
      'invalidEvent',
    );
    expect(error.message).toContain('empty string is a valid delta');
  });

  it('accepts an empty delta text', () => {
    const event = validateEvent({ kind: 'item.delta', eventId: 'a', itemId: 'x', itemSeq: 1, text: '' });
    expect(event.kind).toBe('item.delta');
  });

  it('rejects a non finite serverTime', () => {
    expectLedgerError(
      () =>
        validateEvent({
          kind: 'item.delta',
          eventId: 'a',
          itemId: 'x',
          itemSeq: 1,
          text: 'hi',
          serverTime: Number.POSITIVE_INFINITY,
        }),
      'invalidEvent',
    );
  });

  it('drops an absent serverTime rather than defaulting it', () => {
    const event = validateEvent({ kind: 'item.delta', eventId: 'a', itemId: 'x', itemSeq: 1, text: 'hi' });
    expect('serverTime' in event).toBe(false);
  });

  it('rejects item.started without an ordinal', () => {
    expectLedgerError(() => validateEvent({ kind: 'item.started', eventId: 'a', itemId: 'x' }), 'invalidEvent');
  });

  it('rejects a snapshot whose items are not an array', () => {
    expectLedgerError(() => validateEvent({ kind: 'snapshot', eventId: 'a', items: {} }), 'invalidEvent');
  });

  it('accepts a snapshot with no items', () => {
    const event = validateEvent({ kind: 'snapshot', eventId: 'a', items: [] });
    expect(event.kind).toBe('snapshot');
  });

  it('rejects a snapshot item that is not an object', () => {
    expectLedgerError(() => validateEvent({ kind: 'snapshot', eventId: 'a', items: ['x'] }), 'invalidEvent');
  });

  it('rejects a snapshot item with a non boolean done', () => {
    expectLedgerError(
      () =>
        validateEvent({
          kind: 'snapshot',
          eventId: 'a',
          items: [{ itemId: 'x', ordinal: 0, text: '', appliedThrough: 0 }],
        }),
      'invalidEvent',
    );
  });

  it('rejects a snapshot item with a non string text', () => {
    expectLedgerError(
      () =>
        validateEvent({
          kind: 'snapshot',
          eventId: 'a',
          items: [{ itemId: 'x', ordinal: 0, appliedThrough: 0, done: false }],
        }),
      'invalidEvent',
    );
  });
});

describe('the missing watermark is fatal', () => {
  it('refuses a snapshot item with no appliedThrough and says why', () => {
    const error = expectLedgerError(
      () =>
        validateEvent({
          kind: 'snapshot',
          eventId: 'a',
          items: [{ itemId: 'x', ordinal: 0, text: 'hello', done: false }],
        }),
      'snapshotWatermarkMissing',
    );
    expect(error.message).toContain('appliedThrough');
    expect(error.message).toContain('event ids this client has never seen');
  });

  it('refuses a negative appliedThrough', () => {
    expectLedgerError(
      () =>
        validateEvent({
          kind: 'snapshot',
          eventId: 'a',
          items: [{ itemId: 'x', ordinal: 0, text: '', appliedThrough: -1, done: false }],
        }),
      'snapshotWatermarkMissing',
    );
  });

  it('refuses a snapshot that carries text but claims to contain no deltas', () => {
    const error = expectLedgerError(
      () => validateEvent(snapshot([snapItem('x', 0, 'already here', 0)])),
      'snapshotDiverged',
    );
    expect(error.message).toContain('appliedThrough 0');
  });
});

describe('applying deltas in order', () => {
  it('appends contiguous deltas', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'Hello '), delta('a', 2, 'world.')]);
    expect(ledger.render().text).toBe('Hello world.');
  });

  it('reports the sequences it applied', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    const outcome = ledger.apply(delta('a', 1, 'x'));
    expect(outcome).toEqual({ status: 'applied', itemId: 'a', appliedSeqs: [1] });
  });

  it('counts an empty delta as consuming its sequence', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one'), delta('a', 2, ''), delta('a', 3, ' two')]);
    expect(ledger.item('a').appliedThrough).toBe(3);
    expect(ledger.render().text).toBe('one two');
  });

  it('refuses a delta for an item it has never been told about', () => {
    const ledger = new StreamResumeLedger();
    const error = expectLedgerError(() => ledger.apply(delta('ghost', 1, 'hi')), 'unknownItem');
    expect(error.message).toContain('never seen an item.started');
  });

  it('refuses an item.done for an unknown item', () => {
    const ledger = new StreamResumeLedger();
    expectLedgerError(() => ledger.apply(done('ghost', 3)), 'unknownItem');
  });

  it('treats a repeated item.started as a no op', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    expect(ledger.apply(started('a', 0)).status).toBe('itemStarted');
    expect(ledger.view()).toHaveLength(1);
  });

  it('refuses an item.started that moves an item to a new ordinal', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    expectLedgerError(() => ledger.apply(started('a', 4)), 'ordinalConflict');
  });

  it('refuses two items at the same ordinal', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    const error = expectLedgerError(() => ledger.apply(started('b', 0)), 'ordinalConflict');
    expect(error.message).toContain('already holds');
  });

  it('renders items by ordinal, not by arrival', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('b', 1), started('a', 0), delta('b', 1, 'second'), delta('a', 1, 'first ')]);
    expect(ledger.render().text).toBe('first second');
  });
});

describe('out of order delivery', () => {
  it('holds a delta that arrives ahead of its predecessor', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one ')]);
    const outcome = ledger.apply(delta('a', 3, 'three'));
    expect(outcome).toEqual({ status: 'buffered', itemId: 'a', itemSeq: 3, waitingFor: 2 });
    expect(ledger.render().text).toBe('one ');
  });

  it('drains the buffer once the gap fills', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one '), delta('a', 3, 'three'), delta('a', 4, '!')]);
    const outcome = ledger.apply(delta('a', 2, 'two '));
    expect(outcome).toEqual({ status: 'applied', itemId: 'a', appliedSeqs: [2, 3, 4] });
    expect(ledger.render().text).toBe('one two three!');
  });

  it('reports the gap while one is outstanding', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one'), delta('a', 3, 'three')]);
    const rendered = ledger.render();
    expect(rendered.settled).toBe(false);
    expect(rendered.gaps).toEqual([{ itemId: 'a', waitingFor: 2, bufferedThrough: 3, finalSeq: null }]);
  });

  it('never splices text across a gap', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'the cat '), delta('a', 3, 'the mat')]);
    expect(ledger.render().text).toBe('the cat ');
  });

  it('accepts a repeat of a buffered delta with identical text', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one'), delta('a', 3, 'three')]);
    const outcome = ledger.apply(delta('a', 3, 'three'));
    expect(outcome).toEqual({ status: 'alreadyContained', itemId: 'a', itemSeq: 3 });
  });

  it('refuses two different texts under one buffered sequence number', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one'), delta('a', 3, 'three')]);
    expectLedgerError(() => ledger.apply(delta('a', 3, 'THREE')), 'conflictingDelta');
  });

  it('stops buffering once the gap is clearly a lost delta', () => {
    const ledger = new StreamResumeLedger({ maxPendingPerItem: 2 });
    ledger.applyAll([started('a', 0), delta('a', 1, 'one'), delta('a', 3, 'c'), delta('a', 4, 'd')]);
    const error = expectLedgerError(() => ledger.apply(delta('a', 5, 'e')), 'pendingOverflow');
    expect(error.message).toContain('maxPendingPerItem');
  });
});

describe('reconnect: snapshot followed by replay', () => {
  const original = 'The refund ';
  const missedTwo = 'was issued ';
  const missedThree = 'on Tuesday.';

  function disconnectScenario(): { snap: StateSnapshot; replay: ItemDelta[] } {
    // Deltas 2 and 3 were emitted while the client was offline, so they are
    // already folded into the snapshot text, and the client has never seen
    // their event ids.
    const two = delta('msg', 2, missedTwo);
    const three = delta('msg', 3, missedThree);
    return {
      snap: snapshot([snapItem('msg', 0, original + missedTwo + missedThree, 3)]),
      replay: [two, three],
    };
  }

  it('the naive client duplicates the missed span', () => {
    const naive = new NaiveClient();
    naive.apply(started('msg', 0));
    naive.apply(delta('msg', 1, original));
    const { snap, replay } = disconnectScenario();
    naive.apply(snap);
    for (const event of replay) naive.apply(event);
    expect(naive.render()).toBe('The refund was issued on Tuesday.was issued on Tuesday.');
  });

  it('the ledger does not', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, original)]);
    const { snap, replay } = disconnectScenario();
    ledger.apply(snap);
    for (const event of replay) ledger.apply(event);
    expect(ledger.render().text).toBe('The refund was issued on Tuesday.');
  });

  it('counts the duplications it suppressed', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, original)]);
    const { snap, replay } = disconnectScenario();
    ledger.apply(snap);
    ledger.applyAll(replay);
    expect(ledger.stats().deltasAlreadyContained).toBe(2);
    expect(ledger.stats().duplicateEventIds).toBe(0);
  });

  it('the duplication the naive client makes lands in the middle of the item', () => {
    const naive = new NaiveClient();
    const ledger = new StreamResumeLedger();
    for (const client of [naive, ledger] as const) {
      client.apply(started('msg', 0));
      client.apply(delta('msg', 1, 'Total is '));
    }
    const two = delta('msg', 2, 'forty ');
    const three = delta('msg', 3, 'dollars');
    const snap = snapshot([snapItem('msg', 0, 'Total is forty dollars', 3)]);
    const four = delta('msg', 4, ' exactly.');
    for (const event of [snap, two, three, four]) {
      naive.apply(event);
      ledger.apply(event);
    }
    expect(naive.render()).toBe('Total is forty dollarsforty dollars exactly.');
    expect(ledger.render().text).toBe('Total is forty dollars exactly.');
  });

  it('accepts replay that arrives before the snapshot', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, original)]);
    const { snap, replay } = disconnectScenario();
    ledger.applyAll(replay);
    expect(ledger.render().text).toBe('The refund was issued on Tuesday.');
    ledger.apply(snap);
    expect(ledger.render().text).toBe('The refund was issued on Tuesday.');
  });

  it('lets a snapshot fill a gap that buffered deltas could not', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, original)]);
    // Delta 4 arrives from the live stream before the replay of 2 and 3.
    ledger.apply(delta('msg', 4, ' Thanks.'));
    expect(ledger.render().settled).toBe(false);
    const outcome = ledger.apply(snapshot([snapItem('msg', 0, original + missedTwo + missedThree, 3)]));
    expect(outcome.status).toBe('snapshotMerged');
    expect(ledger.render().text).toBe('The refund was issued on Tuesday. Thanks.');
    expect(ledger.render().settled).toBe(true);
  });

  it('retires buffered deltas the snapshot already contains', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, original)]);
    ledger.apply(delta('msg', 3, missedThree));
    const outcome = ledger.apply(snapshot([snapItem('msg', 0, original + missedTwo + missedThree, 3)]));
    expect(outcome).toMatchObject({ status: 'snapshotMerged', droppedDeltas: 1 });
    expect(ledger.render().text).toBe('The refund was issued on Tuesday.');
  });

  it('adopts an item it never saw start', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(snapshot([snapItem('later', 2, 'appeared while offline', 4)]));
    expect(ledger.item('later').appliedThrough).toBe(4);
    expect(ledger.item('later').text).toBe('appeared while offline');
  });

  it('keeps its own longer text when the snapshot is behind', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, 'one '), delta('msg', 2, 'two ')]);
    ledger.apply(snapshot([snapItem('msg', 0, 'one ', 1)]));
    expect(ledger.item('msg').text).toBe('one two ');
    expect(ledger.item('msg').appliedThrough).toBe(2);
  });

  it('does not resurrect deltas after a stale snapshot rolls nothing back', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, 'one '), delta('msg', 2, 'two ')]);
    ledger.apply(snapshot([snapItem('msg', 0, 'one ', 1)]));
    ledger.apply(delta('msg', 2, 'two '));
    expect(ledger.item('msg').text).toBe('one two ');
  });

  it('survives a full snapshot plus replay cycle repeated twice', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('msg', 0), delta('msg', 1, 'a'), delta('msg', 2, 'b')]);
    const snap = snapshot([snapItem('msg', 0, 'abc', 3)]);
    const three = delta('msg', 3, 'c');
    ledger.apply(snap);
    ledger.apply(three);
    ledger.apply(snapshot([snapItem('msg', 0, 'abc', 3)]));
    ledger.apply(delta('msg', 3, 'c'));
    ledger.apply(delta('msg', 2, 'b'));
    expect(ledger.render().text).toBe('abc');
  });
});

describe('snapshots that contradict the ledger', () => {
  it('refuses a snapshot that omits an item the ledger already holds', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'kept')]);
    const error = expectLedgerError(
      () => ledger.apply(snapshot([snapItem('b', 1, 'other', 1)])),
      'snapshotIncomplete',
    );
    expect(error.message).toContain('does not list item');
  });

  it('refuses a snapshot that lists an item twice', () => {
    const ledger = new StreamResumeLedger();
    expectLedgerError(
      () => ledger.apply(snapshot([snapItem('a', 0, 'x', 1), snapItem('a', 0, 'y', 2)])),
      'invalidEvent',
    );
  });

  it('refuses a snapshot whose text does not extend what was applied', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'the invoice is paid')]);
    const error = expectLedgerError(
      () => ledger.apply(snapshot([snapItem('a', 0, 'the invoice is unpaid', 2)])),
      'snapshotDiverged',
    );
    expect(error.message).toContain('first differ at character');
  });

  it('names the offset where a divergence starts', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'abcdef')]);
    const error = expectLedgerError(() => ledger.apply(snapshot([snapItem('a', 0, 'abcXef', 1)])), 'snapshotDiverged');
    expect(error.message).toContain('character 3');
  });

  it('refuses an older snapshot whose text is not a prefix of the applied text', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'one '), delta('a', 2, 'two')]);
    const error = expectLedgerError(() => ledger.apply(snapshot([snapItem('a', 0, 'oNe ', 1)])), 'snapshotDiverged');
    expect(error.message).toContain('is behind');
  });

  it('catches a client that double applied before the reconnect', () => {
    // This is what the naive client's state looks like at the next snapshot:
    // its text contains a span twice, so it is not a prefix of the truth.
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'sum is '), delta('a', 2, 'ten ten ')]);
    expectLedgerError(() => ledger.apply(snapshot([snapItem('a', 0, 'sum is ten dollars', 3)])), 'snapshotDiverged');
  });

  it('refuses a snapshot that moves an item to a different ordinal', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    expectLedgerError(() => ledger.apply(snapshot([snapItem('a', 5, '', 0)])), 'ordinalConflict');
  });

  it('refuses a snapshot that puts a new item on an occupied ordinal', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    expectLedgerError(
      () => ledger.apply(snapshot([snapItem('a', 0, '', 0), snapItem('b', 0, 'x', 1)])),
      'ordinalConflict',
    );
  });

  it('refuses a snapshot that grew an item past its declared final sequence', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'done text'), done('a', 1)]);
    expectLedgerError(() => ledger.apply(snapshot([snapItem('a', 0, 'done text and more', 2)])), 'postFinalDelta');
  });

  it('refuses a snapshot that finishes an item at a different sequence than item.done did', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), delta('a', 2, 'y'), done('a', 2)]);
    expectLedgerError(() => ledger.apply(snapshot([snapItem('a', 0, 'xy', 1, true)])), 'conflictingDone');
  });

  it('believes a snapshot that reports an item done when item.done was lost', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'complete')]);
    ledger.apply(snapshot([snapItem('a', 0, 'complete', 1, true)]));
    expect(ledger.item('a').complete).toBe(true);
    expect(ledger.finalText()).toBe('complete');
  });

  it('leaves an item open when the snapshot was cut before it finished', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), done('a', 1)]);
    ledger.apply(snapshot([snapItem('a', 0, 'x', 1, false)]));
    expect(ledger.item('a').done).toBe(true);
  });
});

describe('completion', () => {
  it('marks an item complete when the final sequence has arrived', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), delta('a', 2, 'y'), done('a', 2)]);
    expect(ledger.item('a').complete).toBe(true);
  });

  it('accepts an item.done that arrives before the last delta', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), done('a', 2)]);
    expect(ledger.item('a').complete).toBe(false);
    ledger.apply(delta('a', 2, 'y'));
    expect(ledger.item('a').complete).toBe(true);
  });

  it('accepts item.done for an item that produced no text', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), done('a', 0)]);
    expect(ledger.item('a').complete).toBe(true);
    expect(ledger.finalText()).toBe('');
  });

  it('accepts a repeated item.done with the same final sequence', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), done('a', 1)]);
    expect(ledger.apply(done('a', 1)).status).toBe('itemDone');
  });

  it('refuses a second item.done with a different final sequence', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), done('a', 1)]);
    expectLedgerError(() => ledger.apply(done('a', 2)), 'conflictingDone');
  });

  it('refuses an item.done behind text already applied', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), delta('a', 2, 'y')]);
    const error = expectLedgerError(() => ledger.apply(done('a', 1)), 'finalSeqBehind');
    expect(error.message).toContain('already applied text through itemSeq 2');
  });

  it('refuses an item.done that disowns deltas already buffered', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), delta('a', 4, 'z')]);
    expectLedgerError(() => ledger.apply(done('a', 2)), 'postFinalDelta');
  });

  it('refuses a delta past the declared final sequence', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), done('a', 1)]);
    const error = expectLedgerError(() => ledger.apply(delta('a', 2, 'more')), 'postFinalDelta');
    expect(error.message).toContain('declared finished');
  });

  it('still accepts a replay of a delta at or below the final sequence', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), done('a', 1)]);
    expect(ledger.apply(delta('a', 1, 'x')).status).toBe('alreadyContained');
  });

  it('refuses finalText while an item is still open', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x')]);
    const error = expectLedgerError(() => ledger.finalText(), 'incompleteSession');
    expect(error.message).toContain('no item.done');
  });

  it('refuses finalText while a hole remains inside a finished item', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), delta('a', 3, 'z'), done('a', 3)]);
    const error = expectLedgerError(() => ledger.finalText(), 'incompleteSession');
    expect(error.message).toContain('missing itemSeq 2');
  });

  it('returns the joined text once every item is complete', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([
      started('a', 0),
      started('b', 1),
      delta('a', 1, 'first. '),
      delta('b', 1, 'second.'),
      done('a', 1),
      done('b', 1),
    ]);
    expect(ledger.finalText()).toBe('first. second.');
  });
});

describe('ordering by timestamp is not a fix', () => {
  it('an item.done arriving after the next item started is not an error', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([
      started('a', 0),
      delta('a', 1, 'first'),
      started('b', 1),
      delta('b', 1, ' second'),
      done('a', 1),
      done('b', 1),
    ]);
    expect(ledger.finalText()).toBe('first second');
  });

  it('a timestamp sort interleaves concurrent items that tie at the same millisecond', () => {
    const events: SessionEvent[] = [
      started('a', 0, { serverTime: 100 }),
      started('b', 1, { serverTime: 100 }),
      delta('a', 1, 'Hello ', { serverTime: 101 }),
      delta('b', 1, 'Second ', { serverTime: 101 }),
      delta('a', 2, 'world. ', { serverTime: 101 }),
      delta('b', 2, 'item.', { serverTime: 101 }),
    ];
    const sorting = new TimestampSortingClient();
    const ledger = new StreamResumeLedger();
    for (const event of events) {
      sorting.apply(event);
      ledger.apply(event);
    }
    expect(sorting.render()).toBe('Hello Second world. item.');
    expect(ledger.render().text).toBe('Hello world. Second item.');
  });

  it('records a timestamp inversion rather than reordering around it', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([
      started('a', 0),
      delta('a', 1, 'one ', { serverTime: 500 }),
      delta('a', 2, 'two', { serverTime: 480 }),
    ]);
    expect(ledger.stats().timestampInversions).toBe(1);
    expect(ledger.render().text).toBe('one two');
  });

  it('does not count a monotonic clock as an inversion', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([
      started('a', 0),
      delta('a', 1, 'one ', { serverTime: 480 }),
      delta('a', 2, 'two', { serverTime: 500 }),
    ]);
    expect(ledger.stats().timestampInversions).toBe(0);
  });
});

describe('event ids are a fast path, not the mechanism', () => {
  it('suppresses an exact re-delivery by id', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    const event = delta('a', 1, 'once');
    ledger.apply(event);
    expect(ledger.apply(event)).toEqual({ status: 'duplicateEvent', eventId: event.eventId });
    expect(ledger.render().text).toBe('once');
  });

  it('stays correct after an id ages out of the bounded id set', () => {
    const ledger = new StreamResumeLedger({ eventIdMemory: 2 });
    ledger.apply(started('a', 0));
    const first = delta('a', 1, 'alpha ');
    ledger.apply(first);
    ledger.apply(delta('a', 2, 'beta '));
    ledger.apply(delta('a', 3, 'gamma'));
    // `first` is no longer in the id set, so only the watermark can stop it.
    expect(ledger.apply(first).status).toBe('alreadyContained');
    expect(ledger.render().text).toBe('alpha beta gamma');
  });

  it('refuses a replay that changes the text under a sequence number', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'alpha'), delta('a', 2, 'beta')]);
    const error = expectLedgerError(() => ledger.apply(delta('a', 1, 'ALPHA')), 'conflictingDelta');
    expect(error.message).toContain('rebuilt the item');
  });

  it('cannot verify a replay older than the remembered window and says so in the stats', () => {
    const ledger = new StreamResumeLedger({ replayVerifyWindow: 1 });
    ledger.applyAll([started('a', 0), delta('a', 1, 'alpha'), delta('a', 2, 'beta')]);
    expect(ledger.apply(delta('a', 1, 'alpha')).status).toBe('alreadyContained');
    expect(ledger.stats().deltasUnverified).toBe(1);
  });

  it('cannot verify deltas that a snapshot covered, since their boundaries are unknown', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(snapshot([snapItem('a', 0, 'from the snapshot', 4)]));
    expect(ledger.apply(delta('a', 3, 'anything')).status).toBe('alreadyContained');
    expect(ledger.stats().deltasUnverified).toBe(1);
    expect(ledger.item('a').text).toBe('from the snapshot');
  });
});

describe('resume token and stats', () => {
  it('reports a watermark per item, not a single cursor', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([
      started('a', 0),
      started('b', 1),
      delta('a', 1, 'x'),
      delta('a', 2, 'y'),
      delta('b', 1, 'z'),
    ]);
    expect(ledger.resume().items).toEqual([
      { itemId: 'a', appliedThrough: 2, done: false },
      { itemId: 'b', appliedThrough: 1, done: false },
    ]);
  });

  it('does not advance the watermark for a buffered delta', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), delta('a', 5, 'far ahead')]);
    expect(ledger.resume().items[0]?.appliedThrough).toBe(1);
  });

  it('carries the last accepted event id', () => {
    const ledger = new StreamResumeLedger();
    ledger.apply(started('a', 0));
    const last = delta('a', 1, 'x');
    ledger.apply(last);
    expect(ledger.resume().lastEventId).toBe(last.eventId);
  });

  it('starts with a null last event id', () => {
    expect(new StreamResumeLedger().resume().lastEventId).toBeNull();
  });

  it('counts events, applications, and snapshots', () => {
    const ledger = new StreamResumeLedger();
    ledger.applyAll([started('a', 0), delta('a', 1, 'x'), snapshot([snapItem('a', 0, 'x', 1)])]);
    const stats = ledger.stats();
    expect(stats.eventsSeen).toBe(3);
    expect(stats.deltasApplied).toBe(1);
    expect(stats.snapshotsApplied).toBe(1);
  });

  it('hands back a copy of the counters', () => {
    const ledger = new StreamResumeLedger();
    const first = ledger.stats();
    ledger.apply(started('a', 0));
    expect(first.eventsSeen).toBe(0);
    expect(ledger.stats().eventsSeen).toBe(1);
  });
});

describe('options', () => {
  it('refuses a zero replayVerifyWindow', () => {
    expectLedgerError(() => new StreamResumeLedger({ replayVerifyWindow: 0 }), 'badConfig');
  });

  it('refuses a fractional maxPendingPerItem', () => {
    expectLedgerError(() => new StreamResumeLedger({ maxPendingPerItem: 2.5 }), 'badConfig');
  });

  it('refuses a negative eventIdMemory and names the default', () => {
    const error = expectLedgerError(() => new StreamResumeLedger({ eventIdMemory: -1 }), 'badConfig');
    expect(error.message).toContain('4096');
  });
});

describe('a full reconnect, end to end', () => {
  it('produces the same text as an uninterrupted stream', () => {
    const clean = new StreamResumeLedger();
    const interrupted = new StreamResumeLedger();

    const script: SessionEvent[] = [
      started('m1', 0),
      delta('m1', 1, 'Your order '),
      delta('m1', 2, 'shipped on '),
      started('m2', 1),
      delta('m2', 1, ' Tracking is '),
      delta('m1', 3, 'Friday.'),
      delta('m2', 2, 'XYZ123.'),
      done('m1', 3),
      done('m2', 2),
    ];
    for (const event of script) clean.apply(event);
    const expected = clean.finalText();
    expect(expected).toBe('Your order shipped on Friday. Tracking is XYZ123.');

    // The interrupted client sees the first three events, drops the socket,
    // then gets a snapshot cut after everything and a replay from its ack.
    for (const event of script.slice(0, 3)) interrupted.apply(event);
    interrupted.apply(
      snapshot([
        snapItem('m1', 0, 'Your order shipped on Friday.', 3, true),
        snapItem('m2', 1, ' Tracking is XYZ123.', 2, true),
      ]),
    );
    for (const event of script.slice(3)) interrupted.apply(event);

    expect(interrupted.finalText()).toBe(expected);
    expect(interrupted.stats().deltasAlreadyContained).toBeGreaterThan(0);
  });

  it('and the naive client does not', () => {
    const naive = new NaiveClient();
    const script: SessionEvent[] = [
      started('m1', 0),
      delta('m1', 1, 'Your order '),
      delta('m1', 2, 'shipped on '),
      delta('m1', 3, 'Friday.'),
    ];
    for (const event of script.slice(0, 3)) naive.apply(event);
    naive.apply(snapshot([snapItem('m1', 0, 'Your order shipped on Friday.', 3, true)]));
    naive.apply(script[3] as SessionEvent);
    expect(naive.render()).toBe('Your order shipped on Friday.Friday.');
  });
});
