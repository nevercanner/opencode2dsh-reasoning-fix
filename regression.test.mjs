import assert from 'node:assert/strict';
import { parseHostToolMarker, streamDelegateTurn } from './lib/contract-unit.mjs';
const drain = async (turn, tools) => { const out=[]; for await (const c of streamDelegateTurn(turn, tools)) out.push(c); return out; };
const usage = { inputTokens: 1, outputTokens: 1 };

const rm = parseHostToolMarker('思考中\nDSH_TOOL_REQUEST {"tool":"fixture_read","arguments":{"path":"MOCK"}}');
assert.equal(rm?.tool, 'fixture_read');
assert.deepEqual(rm?.arguments, { path: 'MOCK' });

const reasoningOnly = { parts: [{ type: 'reasoning', text: '模型只思考了，没有输出文本' }], usage, finish: 'stop' };
const a = await drain(reasoningOnly, []);
assert.equal(a.some((c) => c.type === 'text-delta' && c.text.includes('模型只思考了')), true);
assert.equal(a.some((c) => c.type === 'reasoning-delta'), false);
assert.equal(a.filter((c) => c.type === 'block-start' && c.blockType === 'text').length, 1);
assert.equal(a.at(-1).reason.kind, 'error');
assert.equal(a.at(-1).reason.failure.code, 'NO_CONCLUSION');

const withMarker = { parts: [{ type: 'reasoning', text: 'DSH_TOOL_REQUEST {"tool":"fixture_read","arguments":{"path":"MOCK"}}' }], usage, finish: 'stop' };
const b = await drain(withMarker, ['fixture_read']);
const tb = b.find((c) => c.type === 'block-end' && c.block?.type === 'tool-call');
assert.equal(tb?.block.name, 'fixture_read');
assert.equal(tb?.block.arguments, '{"path":"MOCK"}');
assert.equal(b.at(-1).reason.kind, 'tool-calls');

const c = await drain(withMarker, []);
assert.equal(c.some((x) => x.type === 'block-end' && x.block?.type === 'tool-call'), false);
assert.equal(c.some((x) => x.type === 'text-delta' && x.text.includes('DSH_TOOL_REQUEST')), true);

console.log('reasoning fallback + marker + no-conclusion regression: PASS');