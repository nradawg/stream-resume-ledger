# stream-resume-ledger

Apply realtime session events idempotently across reconnects, so that a state snapshot followed by delta replay produces the session the server actually sent.

```ts
import { StreamResumeLedger } from 'stream-resume-ledger';

const ledger = new StreamResumeLedger();

socket.on('message', (frame) => {
  ledger.apply(JSON.parse(frame));       // validates, then applies idempotently
  render(ledger.render().text);
});

socket.on('close', () => reconnect(ledger.resume()));   // per item watermarks

// Once every item is finished and no delta is missing:
const transcript = ledger.finalText();   // throws, with detail, if it is not
```

## Deduping by event id is correct until the first reconnect

The obvious client keeps a `Set` of event ids and a string per item. Check the id, append the text, move on. It works for as long as the socket stays up.

On reconnect the server sends a snapshot of the session and then replays the events the client missed. The snapshot is cut at some instant; the deltas emitted between the client's last acknowledged event and that instant are already folded into the snapshot's text. Replay then re-sends those same deltas, because the server is resuming from the client's acknowledgement rather than from the snapshot.

Their event ids are ids the client has never seen. The `Set` lets every one of them through.

```
client has:  "Total is "                      (through itemSeq 1)
snapshot:    "Total is forty dollars"         (cut at itemSeq 3)
replay:      itemSeq 2 "forty "   itemSeq 3 "dollars"    ← unseen event ids
live:        itemSeq 4 " exactly."

id based client:  "Total is forty dollarsforty dollars exactly."
this ledger:      "Total is forty dollars exactly."
```

The duplication lands in the middle of the item, not at the end, because live deltas keep arriving after it. Nothing errors, no schema is violated, and the message simply reads slightly wrong. Both of those clients are in `test/ledger.test.ts`, and the naive one fails there on every reconnect scenario.

## Timestamps do not break the tie

The next patch people reach for is sorting by `serverTime`. It does not work, for two independent reasons.

Concurrent items tie at millisecond resolution, so the comparison is not a total order and the sort falls back to arrival order for exactly the events where arrival order is the thing in question. Two items streaming at once produce this:

```
a/1 t=101 "Hello "     b/1 t=101 "Second "
a/2 t=101 "world. "    b/2 t=101 "item."

sorted by timestamp:  "Hello Second world. item."
```

And more fundamentally, arrival order and per item order genuinely disagree. An `item.done` can legitimately reach the client after the first delta of the next item. Both orderings are correct views of a session whose items overlap, so there is no global sequence a client can reconstruct from what it observes.

So nothing here orders by time. `serverTime` is recorded, and when a later sequence carries an earlier timestamp the ledger counts it in `stats().timestampInversions` rather than acting on it. That number is the evidence that timestamp sorting would have been wrong on your stream.

## Ordering is per item, and the client is told where it is

Every delta carries an `itemSeq` that is contiguous within its item, starting at 1. Every snapshot item declares the `itemSeq` it was cut at, in `appliedThrough`. Application is then a watermark comparison rather than a membership test:

- `itemSeq` at or below the watermark: the text is already inside the item, whatever the event id says. Dropped, and counted in `stats().deltasAlreadyContained`.
- `itemSeq` exactly one past the watermark: appended, and the pending buffer drains behind it.
- `itemSeq` further ahead: held, because the delta in between is still in flight.

Per item rather than global, because a global counter forces the client to receive every item's deltas in order to advance, and items on a realtime session are genuinely concurrent. A session with two items in flight has two independent positions, which is why `resume()` returns a watermark per item instead of a single cursor.

The event id `Set` is still there, and it is still worth being clear about what it is: a fast path for a frame the socket sent twice, not the thing that makes replay idempotent. It is bounded at 4096 ids by default, and that is safe precisely because an id that ages out is still suppressed by the watermark. A client that kept every id forever would be no more correct, only larger.

`appliedThrough` is mandatory. A snapshot item without it is rejected, because a snapshot whose text cannot be tied back to a sequence number is the entire bug in one field.

## Gaps are held, not spliced

When a delta is missing, the ledger does not concatenate across the hole. `render()` returns the contiguous prefix of each item plus `settled: false` and a list of gaps naming the sequence each item is waiting for. `finalText()` refuses outright and names what is missing.

This is the same failure mode as the duplicate. Text spliced over a missing delta reads perfectly and is not what the model said, and by the time it is stored or shown, the hole is invisible. A caller asking for the final transcript is about to do one of those two things.

Buffering is bounded per item. A gap wider than `maxPendingPerItem` is a lost delta rather than a delayed one, and buffering forever turns a dropped frame into unbounded memory growth on a session that can never produce complete text anyway.

## Snapshots merge, they do not replace

A snapshot is cut on the server at a moment with no fixed relationship to the last event the client received, so it can easily be behind the client. Overwriting unconditionally would roll a finished item backwards, and the next replay would then append the rolled back deltas a second time.

So the merge compares watermarks per item and checks the overlap:

- Snapshot ahead of the ledger: the applied text must be a prefix of the snapshot text. It has to be, since the snapshot contains every delta through its cut, including the ones this client applied.
- Snapshot behind the ledger: the snapshot text must be a prefix of the applied text, and the ledger keeps its own longer version.

That prefix check is also what catches the original bug after the fact. A client that double applied a span holds text that is not a prefix of the truth, so the next snapshot diverges and the error names the character offset where the two stories part company.

## What it refuses

Each of these throws a `LedgerError` with a `code`, rather than picking a plausible answer:

| code | the contradiction |
| --- | --- |
| `snapshotWatermarkMissing` | a snapshot item with no `appliedThrough` |
| `snapshotDiverged` | snapshot text that rewrites, rather than extends, applied text |
| `snapshotIncomplete` | a snapshot that omits an item the ledger already holds |
| `conflictingDelta` | one `itemSeq` delivered twice with different text |
| `postFinalDelta` | a delta past the `finalSeq` the server already declared |
| `finalSeqBehind` | `item.done` declaring an end behind text already applied |
| `conflictingDone` | two completion signals disagreeing about the last sequence |
| `ordinalConflict` | two items claiming one position, or an item moving |
| `unknownItem` | a delta for an item whose position was never established |
| `pendingOverflow` | too many deltas stacked behind one unfilled gap |
| `incompleteSession` | `finalText()` while the session still has holes |
| `invalidEvent` | an event off the wire that does not have the required shape |

## Feeding real provider streams

Two adapters turn provider stream events into the events above. Each is stateful, one per stream, and `push()` returns zero or more events to apply.

```ts
import { AnthropicStreamAdapter, OpenAIResponsesAdapter, StreamResumeLedger } from 'stream-resume-ledger';

const ledger = new StreamResumeLedger();
const adapter = new OpenAIResponsesAdapter();      // or new AnthropicStreamAdapter()
for await (const event of stream) ledger.applyAll(adapter.push(event));
```

- `AnthropicStreamAdapter`: Messages stream events. Each content block is an item at its `index`; text, thinking and tool input JSON deltas become text.
- `OpenAIResponsesAdapter`: Responses stream events. Each output item is an item at its `output_index`. A `sequence_number` already seen is dropped as a replay, and a `sequence_number` that skips ahead throws `invalidEvent`, because deltas cannot be numbered per item across an event that never arrived. `lastSequenceNumber` is the value to resume from.

Neither provider sends a per item sequence, so the adapters count deltas as they arrive. The Anthropic stream has no sequence number at all, so a lost event there cannot be detected by the adapter.

## Known limitations

**The protocol has to cooperate.** This module needs a per item sequence number on every delta and a watermark on every snapshot item. If your server emits neither, no client side algorithm recovers the information, and the errors here will tell you so on the first reconnect rather than producing quietly wrong text. That is the intended outcome, but it is a server change, not a drop in fix.

**Replay content verification is windowed.** The ledger remembers the byte boundaries of the last 256 deltas per item, so a re-delivery older than that is dropped on the watermark alone without checking that its text matches. Deltas covered by a snapshot have no known boundaries at all, since a snapshot supplies text and a watermark but not the seams between deltas. Both cases are counted in `stats().deltasUnverified`. Suppression is still exact; only the corruption check is best effort.

**Snapshots must be complete.** A snapshot that omits an item the ledger already holds is rejected, because absence is how a truncated or stale snapshot is detected. If your server sends partial snapshots covering only the active item, this will reject them.

**Ordinals are fixed at creation.** There is no event for reordering or deleting an item. A session that needs either will need a new event kind with its own semantics; accepting a second `item.started` at a different ordinal would move text a reader has already seen.

**Items are concatenated with no separator.** `render()` joins item texts directly in ordinal order. If your rendering needs a newline or a role prefix between items, walk `view()` and join it yourself.

**Memory is bounded but not zero.** One record per item lives for the life of the ledger, including finished ones, since a snapshot can still reference them. A session with an unbounded number of items needs its own retirement policy on top.

## Test

```bash
npm install
npm test   # 96 tests: reconnect replay, snapshot merge, gaps, ordering, malformed events, provider adapters
```

The suite includes the id based client and the timestamp sorting client described above, and asserts on the exact wrong output each of them produces.

## License

MIT
