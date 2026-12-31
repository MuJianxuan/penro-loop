import { createHash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

export type Host = Record<string, any>;
export type BatchInput = ['user/message', Host, { surfaceOp: 'append' | { op: 'replace'; startSeq: number; endSeq: number }; sourceEventSeqs?: number[] }];
export type Position = { turn: number; step: number; assistantSeq: number; assistantId: string; callSeq: number; callId: string };
export type Writer = { position: Position; assistant: Host; call: Host };
export type BatchEvidence = {
  version: 1;
  id: string;
  session: string;
  persistenceId?: string;
  header: string;
  position: Position;
  assistant: string;
  call: string;
  result: { seq: number; id: string; fact: string };
  boundary: { seq: number; turn: number; step: number };
  start: number;
  before: number[];
  after: number[];
  batch: BatchInput[];
};

function json(value: unknown): string {
  return JSON.stringify(value, (_key, item) => item && typeof item === 'object' && !Array.isArray(item)
    ? Object.fromEntries(Object.keys(item).sort().map((key) => [key, item[key]])) : item);
}

export function same(a: unknown, b: unknown): boolean {
  return isDeepStrictEqual(a, b) || json(a) === json(b);
}

export function fact(value: unknown): string {
  return createHash('sha256').update(json(value)).digest('hex');
}

export function headerFact(header: Host): string {
  return fact({ ...header, delegationDepth: header.delegationDepth ?? 0 });
}

export function offset(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

export function own(session: Host, seq: unknown): seq is number {
  return offset(seq) && (typeof session.isOwnSeq === 'function'
    ? session.isOwnSeq(seq) === true
    : offset(session.seq) && offset(session.inheritedEventCount) && seq >= session.inheritedEventCount && seq < session.seq);
}

export function blocks(message?: Host): Host[] {
  return Array.isArray(message?.content) ? message.content : [];
}

export function writerAt(session: Host, assistant: Host | undefined, call: Host | undefined, name: string, single: boolean): Writer | undefined {
  if (!assistant || !call || assistant.type !== 'assistant/message' || call.type !== 'tool/call' ||
      !own(session, assistant.seq) || !own(session, call.seq) || assistant.seq >= call.seq ||
      assistant.surfaceOp !== 'append' || call.surfaceOp !== undefined) return;
  const { turn, step, callId, arguments: args } = call.data ?? {};
  const message = assistant.data?.message;
  if (!offset(turn) || !offset(step) || typeof callId !== 'string' || !callId || call.data.name !== name ||
      assistant.data?.turn !== turn || assistant.data?.step !== step ||
      message?.role !== 'assistant' || typeof message.id !== 'string' || !message.id) return;
  const calls = blocks(message).filter((b) => b.type === 'tool-call');
  const matched = calls.filter((b) => b.id === callId);
  if ((single && calls.length !== 1) || matched.length !== 1 || matched[0].name !== name || !same(matched[0].arguments, args)) return;
  return { position: { turn, step, assistantSeq: assistant.seq, assistantId: message.id, callSeq: call.seq, callId }, assistant, call };
}

export function writerResult(session: Host, writer: Writer, event?: Host): boolean {
  const p = writer.position;
  const message = event?.data?.message;
  return event?.type === 'tool/result' && own(session, event.seq) && event.seq > p.callSeq &&
    event.data.turn === p.turn && event.data.step === p.step && event.surfaceOp === 'append' &&
    Array.isArray(event.sourceEventSeqs) && event.sourceEventSeqs.length === 1 && event.sourceEventSeqs[0] === p.callSeq &&
    message?.role === 'tool' && message.toolCallId === p.callId && typeof message.id === 'string' && !!message.id &&
    typeof message.isError === 'boolean';
}

export function preparedResult(event: Host, text: string): boolean {
  const message = event.data?.message;
  const content = blocks(message);
  return message?.isError === false && event.data.error === undefined && content.length === 1 &&
    content[0].type === 'text' && content[0].text === text;
}

export function message(text: string, source: Host): Host {
  return { id: randomUUID(), role: 'user', content: [{ type: 'text', text }], source };
}

export function applyBatch(before: readonly number[], start: number, batch: readonly BatchInput[]): number[] {
  const after = [...before];
  for (let i = 0; i < batch.length; i++) {
    const [, , { surfaceOp, sourceEventSeqs }] = batch[i];
    if (surfaceOp === 'append') { after.push(start + i); continue; }
    const from = after.indexOf(surfaceOp.startSeq), to = after.indexOf(surfaceOp.endSeq);
    if (from < 0 || to < from || !same(after.slice(from, to + 1), sourceEventSeqs))
      throw Error('DSH replacement range or its complete source list no longer matches the surface');
    after.splice(from, to - from + 1, start + i);
  }
  return after;
}

export function foldSurface(order: number[], event: Host): boolean {
  if (event.surfaceOp === undefined) return true;
  if (event.surfaceOp === 'append') { order.push(event.seq); return true; }
  const op = event.surfaceOp;
  if (op?.op !== 'replace') return false;
  const from = order.indexOf(op.startSeq), to = order.indexOf(op.endSeq);
  if (from < 0 || to < from) return false;
  order.splice(from, to - from + 1, event.seq);
  return true;
}

export function batchMatches(session: Host, evidence: BatchEvidence, events: readonly Host[]): boolean {
  return events.length === evidence.batch.length && events.every((event, i) => {
    const [type, data, opts] = evidence.batch[i];
    return event?.seq === evidence.start + i && own(session, event.seq) && event.type === type &&
      same(event.data, data) && same(event.surfaceOp, opts.surfaceOp) && same(event.sourceEventSeqs, opts.sourceEventSeqs);
  });
}

export async function readSpan(session: Host, from: number, end: number): Promise<readonly Host[]> {
  const entries = await session.readEvents(from, end);
  if (!Array.isArray(entries) || entries.length > end - from || entries.some((item, i) => item?.seq !== from + i))
    throw Error('DSH returned a non-contiguous log range');
  return entries;
}

export function backend(ctx: Host): Host | undefined {
  const store = typeof ctx.get === 'function' ? ctx.get('sessionPersistence') : ctx.sessionPersistence;
  if (typeof store?.stat !== 'function' || typeof store.open !== 'function') return;
  return store;
}

export async function readDisk<T>(ctx: Host, session: Host, length: number, read: (range: (from: number, to: number) => Promise<readonly Host[]>) => Promise<T>): Promise<T> {
  const store = backend(ctx);
  if (!store) throw Error('DSH session persistence service is unavailable');
  const stat = await store.stat(session.id);
  if (!stat?.header || headerFact(stat.header) !== headerFact(session.header))
    throw Error('DSH persistence header does not confirm this session');
  if (offset(stat.eventCount) && stat.eventCount < length) throw Error('DSH persistent log ends before the required evidence');
  const handle = await store.open(session.id, 'read');
  try {
    return await read(async (from, to) => {
      const { events } = await handle.read(from, to - from);
      if (!Array.isArray(events) || events.length > to - from || events.some((event, i) => event?.seq !== from + i))
        throw Error('DSH persistence returned a non-contiguous log range');
      return events;
    });
  } finally {
    await handle.close();
  }
}

export async function verifyLog(
  session: Host,
  e: BatchEvidence,
  text: string,
  read: (from: number, to: number) => Promise<readonly Host[]>,
): Promise<boolean> {
  const at = async (seq: number) => (await read(seq, seq + 1))[0];
  const reads = new Map<number, Promise<Host | undefined>>();
  for (const seq of [e.position.assistantSeq, e.position.callSeq, e.result.seq, e.boundary.seq]) reads.set(seq, at(seq));
  const [assistant, call, result, boundary, batch] = await Promise.all([
    reads.get(e.position.assistantSeq), reads.get(e.position.callSeq), reads.get(e.result.seq),
    reads.get(e.boundary.seq), read(e.start, e.start + e.batch.length),
  ]);
  const writer = writerAt(session, assistant, call, 'penro_context', true);
  return !!writer && same(writer.position, e.position) && fact(assistant) === e.assistant && fact(call) === e.call &&
    !!result && writerResult(session, writer, result) && fact(result) === e.result.fact && result.data.message.id === e.result.id &&
    preparedResult(result, text) && boundary?.type === 'step/start' && own(session, boundary.seq) &&
    boundary.data?.turn === e.boundary.turn && boundary.data?.step === e.boundary.step && batchMatches(session, e, batch);
}
