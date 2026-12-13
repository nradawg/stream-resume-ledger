import { describe, expect, it } from 'vitest';
import { AnthropicStreamAdapter, LedgerError, OpenAIResponsesAdapter, StreamResumeLedger } from '../src/index.js';

const anthropic = [
  { type: 'message_start', message: { id: 'msg_1', role: 'assistant', content: [] } },
  { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
  { type: 'ping' },
  { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Hello ' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'world.' } },
  { type: 'content_block_stop', index: 0 },
  { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'toolu_1', name: 'f', input: {} } },
  { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{"a":' } },
  { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '1}' } },
  { type: 'content_block_stop', index: 1 },
  { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 9 } },
  { type: 'message_stop' },
];

const responses = [
  { type: 'response.created', sequence_number: 0, response: { id: 'resp_1' } },
  { type: 'response.output_item.added', sequence_number: 1, output_index: 0, item: { id: 'msg_a', type: 'message' } },
  { type: 'response.content_part.added', sequence_number: 2, item_id: 'msg_a', output_index: 0, content_index: 0 },
  { type: 'response.output_text.delta', sequence_number: 3, item_id: 'msg_a', output_index: 0, content_index: 0, delta: 'Total is ' },
  { type: 'response.output_text.delta', sequence_number: 4, item_id: 'msg_a', output_index: 0, content_index: 0, delta: 'forty.' },
  { type: 'response.output_text.done', sequence_number: 5, item_id: 'msg_a', output_index: 0, content_index: 0, text: 'Total is forty.' },
  { type: 'response.output_item.done', sequence_number: 6, output_index: 0, item: { id: 'msg_a', type: 'message' } },
  { type: 'response.completed', sequence_number: 7, response: { id: 'resp_1' } },
];

describe('AnthropicStreamAdapter', () => {
  it('feeds a Messages stream into the ledger', () => {
    const adapter = new AnthropicStreamAdapter();
    const ledger = new StreamResumeLedger();
    for (const raw of anthropic) ledger.applyAll(adapter.push(raw));
    expect(ledger.finalText()).toBe('Hello world.{"a":1}');
    expect(ledger.item('msg_1:0').text).toBe('Hello world.');
  });

  it('ignores events with nothing to apply', () => {
    const adapter = new AnthropicStreamAdapter();
    expect(adapter.push({ type: 'ping' })).toEqual([]);
    expect(adapter.push(null)).toEqual([]);
    expect(adapter.push({ type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: 'x' } })).toEqual([]);
  });

  it('numbers deltas per block starting at 1', () => {
    const adapter = new AnthropicStreamAdapter();
    const out = anthropic.flatMap((raw) => adapter.push(raw));
    expect(out.filter((e) => e.kind === 'item.delta').map((e) => (e.kind === 'item.delta' ? e.itemSeq : 0))).toEqual([1, 2, 1, 2]);
    expect(out.filter((e) => e.kind === 'item.done').map((e) => (e.kind === 'item.done' ? e.finalSeq : -1))).toEqual([2, 2]);
  });
});

describe('OpenAIResponsesAdapter', () => {
  it('feeds a Responses stream into the ledger', () => {
    const adapter = new OpenAIResponsesAdapter();
    const ledger = new StreamResumeLedger();
    for (const raw of responses) ledger.applyAll(adapter.push(raw));
    expect(ledger.finalText()).toBe('Total is forty.');
    expect(adapter.lastSequenceNumber).toBe(7);
  });

  it('drops a replayed sequence_number instead of applying it twice', () => {
    const adapter = new OpenAIResponsesAdapter();
    const ledger = new StreamResumeLedger();
    const replayed = [...responses.slice(0, 5), ...responses.slice(3, 5), ...responses.slice(5)];
    for (const raw of replayed) ledger.applyAll(adapter.push(raw));
    expect(ledger.finalText()).toBe('Total is forty.');
  });

  it('refuses a hole in sequence_number', () => {
    const adapter = new OpenAIResponsesAdapter();
    for (const raw of responses.slice(0, 4)) adapter.push(raw);
    let caught: unknown;
    try {
      adapter.push(responses[5]);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(LedgerError);
    expect((caught as LedgerError).code).toBe('invalidEvent');
    expect(adapter.lastSequenceNumber).toBe(3);
  });
});
