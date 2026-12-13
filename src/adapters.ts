/**
 * Adapters from real provider stream events to this ledger's SessionEvent.
 *
 * Neither provider sends a per item sequence, so each adapter counts deltas
 * per item as they arrive. That is only sound when no event was lost, so the
 * OpenAI Responses adapter checks the global `sequence_number` and refuses a
 * hole rather than numbering across it. The Anthropic stream carries no
 * sequence at all; it is one ordered HTTP response and is counted as read.
 */

import { LedgerError } from './errors.js';
import type { SessionEvent } from './events.js';

type Raw = Record<string, unknown>;

function asObject(value: unknown): Raw | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value) ? (value as Raw) : undefined;
}

class Counter {
  private readonly seqs = new Map<string, number>();
  next(itemId: string): number {
    const seq = (this.seqs.get(itemId) ?? 0) + 1;
    this.seqs.set(itemId, seq);
    return seq;
  }
  current(itemId: string): number {
    return this.seqs.get(itemId) ?? 0;
  }
}

/**
 * Anthropic Messages stream events (`message_start`, `content_block_start`,
 * `content_block_delta`, `content_block_stop`). Each content block becomes an
 * item at ordinal `index`. Text, thinking and tool input JSON deltas all
 * become text. Events with nothing to apply (ping, message_delta) return [].
 */
export class AnthropicStreamAdapter {
  private messageId = 'message';
  private readonly counter = new Counter();

  push(raw: unknown): SessionEvent[] {
    const event = asObject(raw);
    if (event === undefined) return [];
    const type = event['type'];
    if (type === 'message_start') {
      const id = asObject(event['message'])?.['id'];
      if (typeof id === 'string' && id.length > 0) this.messageId = id;
      return [];
    }
    const index = event['index'];
    if (typeof index !== 'number') return [];
    const itemId = `${this.messageId}:${index}`;
    if (type === 'content_block_start') {
      return [{ kind: 'item.started', eventId: `${itemId}:start`, itemId, ordinal: index }];
    }
    if (type === 'content_block_stop') {
      return [{ kind: 'item.done', eventId: `${itemId}:done`, itemId, finalSeq: this.counter.current(itemId) }];
    }
    if (type === 'content_block_delta') {
      const delta = asObject(event['delta']);
      const text = delta?.['text'] ?? delta?.['thinking'] ?? delta?.['partial_json'];
      if (typeof text !== 'string') return [];
      const itemSeq = this.counter.next(itemId);
      return [{ kind: 'item.delta', eventId: `${itemId}:${itemSeq}`, itemId, itemSeq, text }];
    }
    return [];
  }
}

/**
 * OpenAI Responses stream events (`response.output_item.added`,
 * `response.output_text.delta`, `response.output_item.done`). Each output
 * item becomes an item at ordinal `output_index`.
 *
 * An event whose `sequence_number` was already seen is a replay and returns
 * []. A `sequence_number` that skips ahead throws, because a per item
 * sequence cannot be counted across an event that never arrived.
 */
export class OpenAIResponsesAdapter {
  private lastSequence: number | undefined;
  private readonly counter = new Counter();

  push(raw: unknown): SessionEvent[] {
    const event = asObject(raw);
    if (event === undefined) return [];
    const sequence = event['sequence_number'];
    if (typeof sequence === 'number') {
      if (this.lastSequence !== undefined) {
        if (sequence <= this.lastSequence) return [];
        if (sequence > this.lastSequence + 1) {
          throw new LedgerError(
            `The Responses stream jumped from sequence_number ${this.lastSequence} to ${sequence}. The events in ` +
              `between never arrived, so the deltas after the hole cannot be numbered per item. Resume the ` +
              `stream from sequence_number ${this.lastSequence} and feed the missing events first.`,
            'invalidEvent',
          );
        }
      }
      this.lastSequence = sequence;
    }
    const type = event['type'];
    const eventId = `seq-${String(sequence)}`;
    if (type === 'response.output_item.added' || type === 'response.output_item.done') {
      const itemId = asObject(event['item'])?.['id'];
      const ordinal = event['output_index'];
      if (typeof itemId !== 'string' || typeof ordinal !== 'number') return [];
      if (type === 'response.output_item.added') return [{ kind: 'item.started', eventId, itemId, ordinal }];
      return [{ kind: 'item.done', eventId, itemId, finalSeq: this.counter.current(itemId) }];
    }
    if (type === 'response.output_text.delta') {
      const itemId = event['item_id'];
      const text = event['delta'];
      if (typeof itemId !== 'string' || typeof text !== 'string') return [];
      return [{ kind: 'item.delta', eventId, itemId, itemSeq: this.counter.next(itemId), text }];
    }
    return [];
  }

  /** The last sequence_number consumed, for resuming with `starting_after`. */
  get lastSequenceNumber(): number | undefined {
    return this.lastSequence;
  }
}
