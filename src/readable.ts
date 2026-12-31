import type { Runtime } from './runtime.ts';
import {
  appendFileSync,
  chmodSync,
  closeSync,
  existsSync,
  openSync,
  readFileSync,
  readSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { estimateNodeTokens } from './measure.ts';
import { boundaries } from './lookup.ts';
import { readable } from './structure-view.ts';

type Original = { id: string; revision: string; first_line: number; last_line: number; complete: boolean };
type Fact = { key: string; node: any };
type Staged = Map<string, { facts: Fact[]; version?: string; adoptedFacts?: Fact[] }>;
type ViewState = {
  sourceOffset: number;
  fileSize: bigint;
  fileMtime: bigint;
  fileIno: bigint;
  lines: number;
  seen: Set<string>;
  records: Original[];
  staged: Staged;
};
const views = new WeakMap<Runtime, ViewState>();
const HEADER = /^@@ ([rx]\d+) revision=([a-f0-9]+) body_lines=(\d+)$/;

const errorText = (error: unknown) => (error instanceof Error ? error.message : String(error));

function bodyOf(node: any): string | undefined {
  if (!node?.complete) return undefined;
  if (node.text !== undefined) return readable(node.text);
  if (Array.isArray(node.messages))
    return node.messages
      .map((message: any) => `message: ${message.role}\n${readable(message.content)}`)
      .join('\n\n');
  return undefined;
}

function statFile(file: string): { size: bigint; mtime: bigint; ino: bigint } | undefined {
  try {
    const stat = statSync(file, { bigint: true });
    return { size: stat.size, mtime: stat.mtimeNs, ino: stat.ino };
  } catch {
    return undefined;
  }
}

function scanFacts(source: string, log: string, staged: Staged, collect: (fact: Fact) => void) {
  for (const line of log.split('\n')) {
    if (!line) continue;
    let event: any;
    try {
      event = JSON.parse(line);
    } catch (error) {
      throw Error(
        `Readable projection blocked: malformed history record at ${source}: ${errorText(error)}. Archive is preserved; rebuild a copy before retrying.`,
      );
    }
    if (event?.kind === 'fact' && event.node?.complete) {
      if (!event.stagedBy) collect(event);
      else {
        const pending = staged.get(event.stagedBy);
        staged.set(event.stagedBy, { ...pending, facts: [...(pending?.facts ?? []), event] });
      }
    } else if (event?.kind === 'version' && event.value?.stagedBy) {
      const pending = staged.get(event.value.stagedBy);
      if (pending) staged.set(event.value.stagedBy, {
        ...pending, version: event.value.id,
        adoptedFacts: pending.facts.filter((fact) => event.value.refs?.[fact.node.id] === fact.key),
      });
    } else if (event?.kind === 'adopt' && event.managed?.action === 'commit') {
      const pending = staged.get(event.managed.id);
      if (pending?.version === event.version) {
        pending?.adoptedFacts?.forEach(collect);
        staged.delete(event.managed.id);
      }
    } else if (event?.kind === 'managed' && event.record?.action === 'stop') {
      staged.delete(event.record.id);
    }
  }
}

function scanLog(root: string): { text: string; records: Original[]; staged: Staged } {
  const source = join(root, 'history.jsonl');
  const records: Original[] = [], staged: Staged = new Map();
  if (!existsSync(source)) return { text: '', records, staged };
  let text = '';
  const seen = new Set<string>();
  let cursor = 0;
  const log = readFileSync(source, 'utf8');
  scanFacts(source, log.slice(0, log.lastIndexOf('\n') + 1), staged, (event) => {
    if (seen.has(event.key)) return;
    const body = bodyOf(event.node);
    if (body === undefined) return;
    const count = body.split('\n').length;
    text += `@@ ${event.node.id} revision=${event.key} body_lines=${count}\n${body}\n`;
    records.push({
      id: event.node.id,
      revision: event.key,
      first_line: cursor + 2,
      last_line: cursor + 1 + count,
      complete: true,
    });
    cursor += count + 1;
    seen.add(event.key);
  });
  return { text, records, staged };
}

function parseProjection(text: string): Original[] | undefined {
  if (text === '') return [];
  const lines = text.split('\n');
  if (lines.at(-1) !== '') return undefined;
  lines.pop();
  const records: Original[] = [];
  let index = 0;
  let cursor = 0;
  while (index < lines.length) {
    const match = HEADER.exec(lines[index]);
    if (!match) return undefined;
    const count = Number(match[3]);
    if (!Number.isSafeInteger(count) || count < 1) return undefined;
    if (index + 1 + count > lines.length) return undefined;
    records.push({
      id: match[1],
      revision: match[2],
      first_line: cursor + 2,
      last_line: cursor + 1 + count,
      complete: true,
    });
    index += 1 + count;
    cursor += 1 + count;
  }
  return records;
}

function writeProjection(file: string, text: string): void {
  const tmp = `${file}.${randomUUID()}.tmp`;
  try {
    writeFileSync(tmp, text, { mode: 0o600, flag: 'wx' });
    if (statSync(tmp).size !== Buffer.byteLength(text)) throw Error('short projection write');
    renameSync(tmp, file);
    chmodSync(file, 0o600);
  } catch (error) {
    try {
      rmSync(tmp, { force: true });
    } catch {
      /* Best effort cleanup; the source history remains authoritative. */
    }
    throw Error(
      `Readable projection write failed at ${file}: ${errorText(error)}. Committed history remains authoritative; retry sync.`,
      { cause: error },
    );
  }
}

function appendProjection(file: string, addition: string, before: bigint): void {
  try {
    appendFileSync(file, addition, { mode: 0o600 });
  } catch (error) {
    throw Error(
      `Readable projection append failed at ${file}: ${errorText(error)}. Committed history remains authoritative; retry sync.`,
      { cause: error },
    );
  }
  const stat = statFile(file);
  if (!stat || stat.size !== before + BigInt(Buffer.byteLength(addition))) {
    throw Error(
      `Readable projection short write at ${file}. Committed history remains authoritative; retry sync.`,
    );
  }
}

function cachedMatches(state: ViewState | undefined, sourceSize: number, dest: ReturnType<typeof statFile>) {
  if (!state || !dest) return false;
  return (
    state.sourceOffset === sourceSize &&
    state.fileSize === dest.size &&
    state.fileMtime === dest.mtime &&
    state.fileIno === dest.ino
  );
}

export function plannedProjection(root: string): { text: string; records: Original[] } {
  return scanLog(root);
}

export function currentRows(core: Runtime) {
  return core
    .view()
    .map((node) => ({
      id: node.id,
      tokens: estimateNodeTokens(node),
      selectable: node.complete,
      ...boundaries(node.messages?.map((message) => message.content) ?? [node.text ?? '']),
      ...(node.messages ? { messages: node.messages } : { content: node.text }),
    }));
}

/** Append a readable projection once per complete revision, without per-message files. */
export function refreshOrganization(core: Runtime): Original[] {
  const root = core.storage.directory,
    source = join(root, 'history.jsonl'),
    file = join(root, 'history.txt');
  const state = views.get(core);
  if (!existsSync(source)) {
    if (state) return state.records;
    if (!existsSync(file)) return [];
    return parseProjection(readFileSync(file, 'utf8')) ?? [];
  }
  const sourceStat = statSync(source);
  const dest = statFile(file);
  if (cachedMatches(state, sourceStat.size, dest)) return state!.records;
  const destMatches = (expected: ViewState | undefined, current: ReturnType<typeof statFile>) =>
    Boolean(
      expected &&
        current &&
        expected.fileSize === current.size &&
        expected.fileMtime === current.mtime &&
        expected.fileIno === current.ino,
    );
  if (
    state &&
    dest &&
    destMatches(state, dest) &&
    sourceStat.size > state.sourceOffset &&
    state.sourceOffset <= sourceStat.size
  ) {
    const length = sourceStat.size - state.sourceOffset;
    const buffer = Buffer.alloc(length);
    const fd = openSync(source, 'r');
    try {
      readSync(fd, buffer, 0, length, state.sourceOffset);
    } finally {
      closeSync(fd);
    }
    const completeBytes = buffer.lastIndexOf(0x0a) + 1;
    if (completeBytes <= 0) return state.records;
    const chunk = buffer.subarray(0, completeBytes);
    let addition = '';
    let cursor = state.lines;
    const records = [...state.records];
    const seen = new Set(state.seen), staged = new Map(state.staged);
    scanFacts(source, chunk.toString('utf8'), staged, (event) => {
      if (seen.has(event.key)) return;
      const body = bodyOf(event.node);
      if (body === undefined) return;
      const count = body.split('\n').length;
      addition += `@@ ${event.node.id} revision=${event.key} body_lines=${count}\n${body}\n`;
      records.push({
        id: event.node.id,
        revision: event.key,
        first_line: cursor + 2,
        last_line: cursor + 1 + count,
        complete: true,
      });
      cursor += count + 1;
      seen.add(event.key);
    });
    if (addition) appendProjection(file, addition, state.fileSize);
    const nextDest = statFile(file);
    if (!nextDest) throw Error(`Readable projection disappeared at ${file}; retry sync.`);
    views.set(core, {
      sourceOffset: state.sourceOffset + completeBytes,
      fileSize: nextDest.size,
      fileMtime: nextDest.mtime,
      fileIno: nextDest.ino,
      lines: cursor,
      seen,
      records,
      staged,
    });
    return records;
  }
  const expected = scanLog(root);
  let existing: string | undefined;
  try {
    existing = existsSync(file) ? readFileSync(file, 'utf8') : undefined;
  } catch {
    existing = undefined;
  }
  if (existing !== expected.text || parseProjection(existing ?? '') === undefined) {
    writeProjection(file, expected.text);
  } else if (existsSync(file)) {
    try {
      chmodSync(file, 0o600);
    } catch {
      /* Projection exists and is valid; chmod may be unsupported on the filesystem. */
    }
  }
  const finalStat = statFile(file);
  if (finalStat)
    views.set(core, {
      sourceOffset: sourceStat.size,
      fileSize: finalStat.size,
      fileMtime: finalStat.mtime,
      fileIno: finalStat.ino,
      lines: expected.records.at(-1)?.last_line ?? 0,
      seen: new Set(expected.records.map((record) => record.revision)),
      records: expected.records,
      staged: expected.staged,
    });
  return expected.records;
}
