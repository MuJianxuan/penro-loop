import { createHash, randomUUID } from 'node:crypto';
import { existsSync, openSync, closeSync, readFileSync, readSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import type { HostedIntent } from '../src/managed.ts';
import type { ToolPreview } from '../src/offload.ts';
import { defaults, footer, loadPreferences, settings, starline } from './pi-settings.ts';
import {
  PenroLoop,
  renderMessages,
  sessionDirectory,
  type ContentBlock,
  type HostOptions,
  type Message,
  type MessageContent,
} from '../src/spi.ts';
import { summaryMessage, receiptMessage, withContextInstructions, contextInstructions } from '../src/prompts.ts';
import { formatHits } from '../src/lookup.ts';
import { PiSession } from './pi-session.ts';
import { parsePenroContextArgs, tool } from '../src/tool.ts';
import type { Replacement } from '../src/archive.ts';
import { classifyNoticeKind, type NoticeKind } from '../src/context-map.ts';
import { estimateTextTokens } from '../src/measure.ts';

// Only the host-owned event boundary is dynamic. No SDK resolution at load time.
type Host = Record<string, any>;
type AgentMessage = Host;
export type PiOptions = HostOptions & {
  agentDir?: string;
  storageRoot?: string;
  reserveTokens?: number;
  onCore?: (core: PenroLoop) => void;
};
function blocks(m: AgentMessage): Host[] {
  return Array.isArray(m.content) ? m.content : [];
}
function messageKey(message: AgentMessage): string {
  const value = JSON.stringify({
    role: message.role,
    content: 'content' in message ? message.content : message,
    toolCallId: 'toolCallId' in message ? message.toolCallId : undefined,
  });
  return createHash('sha256').update(value).digest('hex');
}

export function publicMessage(message: AgentMessage, id: string): Message {
  if (!('content' in message)) {
    const content = String(message.summary ?? message.output ?? JSON.stringify(message));
    return { id, role: message.role, content };
  }
  const content: MessageContent =
    typeof message.content === 'string'
      ? message.content
      : blocks(message).map((block): ContentBlock => {
          if (block.type === 'toolCall')
            return { type: 'tool_call', name: String(block.name ?? ''), arguments: block.arguments };
          if (block.type === 'text') return { type: 'text', text: String(block.text ?? '') };
          if (block.type === 'thinking') return { type: 'thinking', text: String(block.thinking ?? '') };
          return block as ContentBlock;
        });
  return {
    id,
    role: message.role,
    content,
    calls:
      message.role === 'assistant'
        ? blocks(message)
            .filter((block) => block.type === 'toolCall')
            .map((block) => block.id)
        : [],
    bodyContent:
      message.role === 'assistant' &&
      blocks(message).some((block) => block.type !== 'toolCall' && block.type !== 'thinking')
        ? JSON.stringify(
            blocks(message).filter((block) => block.type !== 'toolCall' && block.type !== 'thinking'),
          )
        : undefined,
    callContents:
      message.role === 'assistant'
        ? Object.fromEntries(
            blocks(message)
              .filter((block) => block.type === 'toolCall')
              .map((block) => [block.id, `${block.name} ${JSON.stringify(block.arguments)}`]),
          )
        : undefined,
    ...(message.role === 'toolResult' && message.isError === true ? { isError: true } : {}),
    resultFor: message.role === 'toolResult' ? message.toolCallId : undefined,
  };
}

export function deferStaleThreshold(
  event: Host,
  receipts: Readonly<Record<string, string>> | ReadonlySet<string>,
) {
  if (event.reason !== 'threshold') return false;
  const has = (id: string) =>
    receipts instanceof Set ? receipts.has(id) : Object.hasOwn(receipts, id);
  for (const entry of [...(event.branchEntries ?? [])].reverse()) {
    if (entry.type === 'compaction') return false;
    const m = entry.message;
    if (m?.role !== 'assistant' || !m.usage || ['error', 'aborted'].includes(m.stopReason)) continue;
    return blocks(m).some((b) => b.type === 'toolCall' && has(b.id));
  }
  return false;
}
export const overheadMargin = (window: number) => Math.min(8000, Math.round(0.08 * window));
function hasRoom(messages: AgentMessage[], window: number, estimate = estimateTextTokens) {
  return (
    messages.reduce((n, m) => n + estimate(JSON.stringify(m.content ?? m)), 0) + overheadMargin(window) <
    0.85 * window
  );
}
export function phantomLengthThreshold(
  messages: AgentMessage[],
  window: number,
  estimate = estimateTextTokens,
) {
  const last = messages.findLast((m) => m.role === 'assistant');
  if (last?.stopReason !== 'length') return false;
  const text = blocks(last)
    .filter((b) => b.type === 'text')
    .map((b) => b.text)
    .join('')
    .trim();
  const thinking = blocks(last)
    .filter((b) => b.type === 'thinking')
    .map((b) => b.thinking)
    .join('');
  return thinking.length < 1000 && text.length < 64 && hasRoom(messages, window, estimate);
}
interface SnapshotEntry {
  sourceEntry: Host;
  messages: AgentMessage[];
}
interface Snapshot {
  messages: AgentMessage[];
  entries?: SnapshotEntry[];
  scope?: { branch: string[]; boundary?: string };
  pathVerified?: boolean;
  hostProjection?: boolean;
}
interface PiReplacement {
  intent: HostedIntent;
  file: string;
  assistant: string;
  turn: number;
  signal?: AbortSignal;
  result?: string;
  failure?: string;
}
interface PiPreview {
  saved: ToolPreview;
  content: Host[];
  structuredContent?: unknown;
  toolName: string;
  signal?: AbortSignal;
  executed?: { result: Host; isError: boolean } | null;
}
interface PiRun {
  turn: number;
  requestTurn?: number;
  sampledTurn?: number;
  turns: Set<string>;
  drafts: Map<string, PiPreview>;
  previews: { assistant: string; result: string; call: string; preview: PiPreview }[];
  replacement?: PiReplacement;
}
function storedMessage(ctx: Host, id: unknown): AgentMessage | undefined {
  if (typeof id !== 'string') return undefined;
  const entry = ctx.sessionManager?.getEntry?.(id);
  return entry?.type === 'message' && entry.id === id ? entry.message : undefined;
}
function matchesReplacement(message: AgentMessage | undefined, trial: PiReplacement) {
  if (message?.role !== 'toolResult' || message.toolCallId !== trial.intent.callId ||
      message.toolName !== 'penro_context' || message.isError !== false) return false;
  return isDeepStrictEqual(message.content, [{ type: 'text', text: trial.intent.text }]);
}
function replaceCall(message: AgentMessage | undefined, callId: string, args?: Host) {
  if (message?.role !== 'assistant') return false;
  const calls = blocks(message).filter((block) => block.type === 'toolCall');
  if (calls.length !== 1 || calls[0].id !== callId || calls[0].name !== 'penro_context') return false;
  try {
    const bound = typeof calls[0].arguments === 'string' ? JSON.parse(calls[0].arguments) : calls[0].arguments;
    return bound?.action === 'replace' && (!args || isDeepStrictEqual(bound, args));
  } catch {
    return false;
  }
}
interface FallbackState {
  nonce?: string;
  current?: { ids: string[]; keys: string[]; open: string[] };
}
function entryMessages(entry: Host): AgentMessage[] {
  if (entry.type === 'message') return entry.message ? [entry.message] : [];
  if (entry.type === 'custom_message')
    return [
      {
        role: 'custom',
        customType: entry.customType,
        content: entry.content ?? [],
        display: entry.display,
        details: entry.details,
        timestamp: entry.timestamp ? new Date(entry.timestamp).getTime() : undefined,
      },
    ];
  if (entry.type === 'branch_summary')
    return entry.summary
      ? [
          {
            role: 'branchSummary',
            summary: entry.summary,
            fromId: entry.fromId,
            timestamp: entry.timestamp ? new Date(entry.timestamp).getTime() : undefined,
          },
        ]
      : [];
  if (entry.type === 'compaction') {
    const summary = {
      role: 'compactionSummary',
      summary: entry.summary,
      tokensBefore: entry.tokensBefore,
      timestamp: entry.timestamp ? new Date(entry.timestamp).getTime() : undefined,
    };
    return entry.systemMessage ? [entry.systemMessage, summary] : [summary];
  }
  return [];
}
function contextPath(path: Host[]): Host[] {
  let compaction: Host | undefined;
  for (const entry of path) if (entry?.type === 'compaction') compaction = entry;
  if (!compaction) return path;
  const index = path.findIndex((entry) => entry.id === compaction!.id);
  if (index < 0) return path;
  const out: Host[] = [compaction];
  let found = false;
  for (let i = 0; i < index; i++) {
    const entry = path[i];
    if (entry.id === compaction.firstKeptEntryId) found = true;
    if (found && !(entry.type === 'message' && entry.message?.role === 'system')) out.push(entry);
  }
  for (let i = index + 1; i < path.length; i++) out.push(path[i]);
  return out;
}
function projectEntries(path: Host[]): SnapshotEntry[] {
  const context = contextPath(path);
  const edits = new Map<string, Host>();
  for (const entry of context)
    if (entry.type === 'context_edit' && typeof entry.id === 'string') edits.set(entry.targetId, entry);
  return context.map((sourceEntry, index) => {
    let messages = sourceEntry.type === 'compaction' && index > 0 ? [] : entryMessages(sourceEntry);
    const edit = edits.get(sourceEntry.id);
    if (edit && messages.length) {
      const replacement = edit.replacement;
      if (replacement === null) messages = [];
      else
        messages = messages.map((message) => {
          if (!['user', 'assistant', 'toolResult', 'custom'].includes(message.role)) return message;
          const content =
            (message.role === 'assistant' || message.role === 'toolResult') &&
            typeof replacement.content === 'string'
              ? [{ type: 'text', text: replacement.content }]
              : replacement.content;
          return { ...message, content };
        });
    }
    return { sourceEntry, messages };
  });
}
function snapshot(ctx: Host): Snapshot | undefined {
  const sm = ctx.sessionManager;
  const proj = sm?.buildSessionProjection?.();
  const branch = sm?.getBranch?.();
  const branchIds = Array.isArray(branch) && branch.length > 0 && branch.every((e: Host) => typeof e?.id === 'string');
  const projEntries =
    Array.isArray(proj?.entries) &&
    proj.entries.length > 0 &&
    proj.entries.every((e: Host) => typeof e?.sourceEntry?.id === 'string')
      ? proj.entries.map((e: Host) => ({
          sourceEntry: e.sourceEntry,
          messages: Array.isArray(e.messages) ? e.messages : [],
        }))
      : undefined;
  const builtContext = projEntries ? undefined : sm?.buildContextEntries?.();
  let entries: SnapshotEntry[] | undefined = projEntries;
  let messages: AgentMessage[] | undefined;
  if (entries) messages = Array.isArray(proj?.messages) ? proj.messages : entries.flatMap((e) => e.messages);
  else if (
    Array.isArray(builtContext) &&
    builtContext.length > 0 &&
    builtContext.every((e: Host) => typeof e?.id === 'string')
  ) {
    entries = projectEntries(builtContext);
    messages = entries.flatMap((e) => e.messages);
  } else if (branchIds) {
    entries = projectEntries(branch);
    messages = entries.flatMap((e) => e.messages);
  } else if (Array.isArray(proj?.messages)) {
    messages = proj.messages;
  } else {
    const context = sm?.buildSessionContext?.();
    if (Array.isArray(context?.messages)) messages = context.messages;
    else if (Array.isArray(branch) && branch.every((e: Host) => e?.type === 'message' || !e?.type)) {
      messages = branch.flatMap((e: Host) => (e.type === 'message' ? [e.message] : e.type ? [] : [e]));
    } else if (Array.isArray(branch)) {
      messages = projectEntries(branch).flatMap((e) => e.messages);
    }
  }
  if (!Array.isArray(messages)) return undefined;
  if (entries) {
    const pathIds: string[] = [];
    if (branchIds) {
      for (const entry of branch) if (entry.type !== 'label') pathIds.push(entry.id);
    } else {
      for (const entry of entries) if (typeof entry.sourceEntry?.id === 'string') pathIds.push(entry.sourceEntry.id);
    }
    const ids = [...new Set(pathIds)];
    const boundary = branchIds
      ? ids.at(-1)
      : entries[0]?.sourceEntry?.type === 'compaction'
        ? entries[0].sourceEntry.id
        : ids.at(-1);
    return {
      messages,
      entries,
      scope: ids.length ? { branch: ids, boundary } : undefined,
      pathVerified: branchIds,
      hostProjection: Boolean(projEntries),
    };
  }
  return { messages };
}
function resultText(message: Host): string {
  if (typeof message?.content === 'string') return message.content;
  return blocks(message)
    .filter((block) => block?.type === 'text')
    .map((block) => String(block.text ?? ''))
    .join('\n');
}
function validateReceipts(core: PenroLoop, messages: AgentMessage[], toolName = 'penro_context'): Set<string> {
  const valid = new Set<string>();
  const receipts = core.receipts;
  const wanted = new Set(Object.keys(receipts));
  if (!wanted.size) return valid;
  const callsById = new Map<string, { call: Host; toolCalls: number }[]>();
  const resultsById = new Map<string, { result: Host; text: string }[]>();
  for (const message of messages) {
    if (message?.role === 'assistant') {
      const parts = blocks(message);
      let toolCalls = 0;
      for (const block of parts) if (block?.type === 'toolCall') toolCalls++;
      if (!toolCalls) continue;
      for (const block of parts) {
        if (block?.type !== 'toolCall' || typeof block.id !== 'string') continue;
        const id = block.id;
        if (!wanted.has(id)) continue;
        const list = callsById.get(id);
        if (list) list.push({ call: block, toolCalls });
        else callsById.set(id, [{ call: block, toolCalls }]);
      }
    } else if (message?.role === 'toolResult' && typeof message.toolCallId === 'string') {
      const id = message.toolCallId;
      if (!wanted.has(id)) continue;
      const entry = { result: message, text: resultText(message).trim() };
      const list = resultsById.get(id);
      if (list) list.push(entry);
      else resultsById.set(id, [entry]);
    }
  }
  for (const callId of wanted) {
    const calls = callsById.get(callId) ?? [];
    const results = resultsById.get(callId) ?? [];
    if (calls.length !== 1 || results.length !== 1) continue;
    const { call, toolCalls } = calls[0];
    if (call.name !== toolName || toolCalls !== 1) continue;
    let args: Host | undefined;
    try {
      args = typeof call.arguments === 'string' ? JSON.parse(call.arguments) : call.arguments;
    } catch {
      args = undefined;
    }
    if (!args || args.action !== 'replace') continue;
    const commit = core.receiptCommit(callId);
    if (!commit) continue;
    if (!core.receiptActive(callId)) continue;
    const { result, text } = results[0];
    if (result.isError === true) continue;
    const details =
      result.details && typeof result.details === 'object' ? (result.details as Host) : undefined;
    const resultName = result.toolName ?? details?.toolName;
    if (resultName !== undefined && resultName !== toolName) continue;
    if (details?.commit !== undefined && details.commit !== commit) continue;
    if (details?.status !== undefined && details.status !== 'replaced') continue;
    const stored = receipts[callId];
    if (text === '' || text !== stored.trim()) continue;
    valid.add(callId);
  }
  return valid;
}
function openToolCalls(messages: AgentMessage[]): Set<string> {
  const open = new Set<string>();
  for (const message of messages) {
    if (message.role === 'assistant') {
      for (const block of blocks(message))
        if (block?.type === 'toolCall' && block.id) open.add(String(block.id));
    } else if (message.role === 'toolResult' && message.toolCallId) {
      open.delete(String(message.toolCallId));
    }
  }
  return open;
}
function fallbackIds(body: AgentMessage[], state: FallbackState): string[] {
  const keys = body.map(messageKey);
  const previous = state.current;
  const nonce = (state.nonce ??= randomUUID().slice(0, 12));
  const snapshotHash = createHash('sha256').update(JSON.stringify(keys)).digest('hex').slice(0, 16);
  const fresh = (index: number) => `fb:${nonce}:${snapshotHash}:${index}`;
  if (
    previous &&
    previous.keys.length === keys.length &&
    previous.keys.every((key, index) => key === keys[index])
  )
    return previous.ids;
  let ids: string[] | undefined;
  if (previous && previous.keys.length > 0 && previous.keys.length < keys.length) {
    let isPrefix = true;
    for (let i = 0; i < previous.keys.length; i++) {
      if (previous.keys[i] !== keys[i]) {
        isPrefix = false;
        break;
      }
    }
    if (isPrefix) {
      const open = new Set(previous.open);
      let inTurnAppend = true;
      for (let i = previous.keys.length; i < body.length; i++) {
        const message = body[i];
        if (message.role === 'toolResult') {
          const id = String(message.toolCallId ?? '');
          if (!id || !open.has(id)) {
            inTurnAppend = false;
            break;
          }
          open.delete(id);
        } else if (message.role === 'assistant') {
          if (open.size) {
            inTurnAppend = false;
            break;
          }
          for (const block of blocks(message))
            if (block?.type === 'toolCall' && block.id) open.add(String(block.id));
        } else {
          inTurnAppend = false;
          break;
        }
      }
      if (inTurnAppend)
        ids = keys.map((_, index) => (index < previous.ids.length ? previous.ids[index] : fresh(index)));
    }
  }
  if (!ids) ids = keys.map((_, index) => fresh(index));
  state.current = { ids, keys, open: [...openToolCalls(body)] };
  return ids;
}

function previousSession(path: string) {
  const fd = openSync(path, 'r');
  try {
    const buffer = Buffer.alloc(65536);
    const header = JSON.parse(buffer.toString('utf8', 0, readSync(fd, buffer)).split('\n', 1)[0]);
    return header.type === 'session' && typeof header.id === 'string' ? header.id : undefined;
  } finally {
    closeSync(fd);
  }
}
function prepareHostRecords(snap: Snapshot, core: PenroLoop, options: { fallback?: FallbackState } = {}) {
  core.setHostContext({ strict: true, scope: snap.scope });
  const prefix: AgentMessage[] = [], originals = new Map<string, AgentMessage>(), records: Message[] = [];
  const receipts = validateReceipts(core, snap.messages);
  const slots = snap.entries
    ? snap.entries.flatMap((row) => row.messages.map((message, index) => ({ id: row.sourceEntry.id + ':' + index, message })))
    : (() => {
        for (const m of snap.messages) { if (m.role !== 'system') break; prefix.push(m); }
        const body = snap.messages.filter((m) => m.role !== 'system');
        const ids = fallbackIds(body, options.fallback ?? {});
        return body.map((message, index) => ({ id: ids[index], message }));
      })();
  const retained = new Set(slots.map((slot) => slot.id));
  for (const { id, message } of slots) {
    if (message.role === 'system') {
      if (!records.length) prefix.push(message);
      continue;
    }
    const receipt = message.role === 'toolResult' && receipts.has(message.toolCallId);
    const original = !receipt ? message : {
      role: 'user', content: receiptMessage(core.receipts[message.toolCallId]), timestamp: message.timestamp,
    };
    originals.set(id, original);
    const record = publicMessage(original, id);
    if (receipt) record.receipt = true;
    if (message.role === 'compactionSummary') {
      const replacement = core.resolveHostReplacement(id, { summary: message.summary, retainedIds: retained });
      if (replacement) record.replacement = replacement;
    }
    records.push(record);
  }
  return { prefix, originals, records, receipts };
}
function matchesRequest(snap: Snapshot, messages: AgentMessage[]) {
  const visible = messages.some((m) => m.role === 'system') ? snap.messages : snap.messages.filter((m) => m.role !== 'system');
  return isDeepStrictEqual(visible, messages);
}
function isolateFailedLegacy(snap: Snapshot, core: PiSession) {
  const receipts = core.receipts;
  if (!Object.keys(receipts).length || !snap.pathVerified || !snap.entries) return false;
  const calls = new Map<string, string | null>();
  const results = new Map<string, boolean | null>();
  for (const { sourceEntry } of snap.entries) {
    const m = sourceEntry.type === 'message' && sourceEntry.message;
    if (m?.role === 'assistant') {
      const toolCalls = blocks(m).filter((b) => b.type === 'toolCall');
      for (const call of toolCalls) {
        if (!Object.hasOwn(receipts, call.id)) continue;
        calls.set(call.id, calls.has(call.id) || toolCalls.length !== 1 || call.name !== 'penro_context'
          ? null : sourceEntry.id + ':0');
      }
    } else if (m?.role === 'toolResult' && Object.hasOwn(receipts, m.toolCallId)) {
      results.set(m.toolCallId, results.has(m.toolCallId) ? null : m.isError === true && m.toolName === 'penro_context');
    }
  }
  let unsafe = false;
  for (const [id, failed] of results) {
    if (!failed) continue;
    const assistant = calls.get(id);
    try {
      if (!assistant || !core.quarantineLegacy(id, assistant)) unsafe = true;
    } catch {
      unsafe = true;
    }
  }
  return unsafe;
}
function exchangeDetailed(
  snap: Snapshot,
  core: PiSession,
  options: { request?: AgentMessage[]; aligned?: boolean; fallback?: FallbackState; afterSync?: (safe: boolean) => boolean } = {},
) {
  const legacyConflict = isolateFailedLegacy(snap, core);
  const built = prepareHostRecords(snap, core, options);
  let nodes = core.syncFromHost(built.records, { strict: true, scope: snap.scope }, built.receipts);
  const aligned = !legacyConflict && (options.aligned ?? true);
  if (options.afterSync?.(aligned)) nodes = core.view();
  if (options.request && !aligned) return { messages: options.request, receipts: built.receipts, aligned };
  const projectedReceipts = new Set(built.receipts);
  const rendered = renderMessages(nodes, built.originals, (node) => {
    if (!node.receiptFrom) return { role: 'user', content: summaryMessage(node), timestamp: 0 };
    const result = built.originals.get(node.receiptFrom);
    if (result?.role === 'toolResult') projectedReceipts.add(result.toolCallId);
    return { role: 'user', content: node.messages![0].content, timestamp: result?.timestamp ?? 0 };
  });
  const messages = !options.request || options.request[0]?.role === 'system' ? [...built.prefix, ...rendered] : rendered;
  return { messages, receipts: projectedReceipts, aligned };
}
function notifyDegraded(ctx: Host, core: PenroLoop) {
  for (const warning of core.drainWarnings()) ctx.ui?.notify?.(warning, 'warning');
}
function observe(core: PenroLoop, m: Host) {
  if (m?.role !== 'assistant' || !m.usage || ['error', 'aborted'].includes(m.stopReason)) return;
  const u = m.usage;
  const cached: number | undefined = u.cacheRead ?? u.input_tokens_details?.cached_tokens;
  const input = u.input_tokens ?? u.input + (u.cacheRead ?? 0) + (u.cacheWrite ?? 0);
  if (!Number.isSafeInteger(input)) return;
  core.recordUsage({ input, cached, output: u.output ?? u.output_tokens ?? 0, cost: u.cost?.total });
  return { cached };
}
function tokens(n: number) {
  return n < 1000 ? String(n) : Number((n / 1000).toFixed(1)) + 'K';
}
const DEFAULT_PI_RESERVE_TOKENS = 16384;

function readJsonObject(path: string): Record<string, any> | undefined {
  if (!existsSync(path)) return undefined;
  try {
    const parsed = JSON.parse(readFileSync(path, 'utf8'));
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function finiteNonNegative(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : undefined;
}

/**
 * Align Penro Loop's usable window with Pi's compaction reserveTokens (including
 * per-model `compaction.modelOverrides`) so Penro Loop acts before host compaction.
 */
export function resolvePiReserveTokens(
  window: number,
  options: PiOptions,
  pi: Host,
  ctx: Host,
  agentDir: string,
  model = ctx.model,
): number {
  const defaultReserve = Math.min(DEFAULT_PI_RESERVE_TOKENS, Math.floor(window / 2));
  if (options.reserveTokens !== undefined) {
    return Math.min(Math.max(0, options.reserveTokens), Math.max(0, window - 1));
  }
  let compaction: Host | undefined;
  try {
    compaction = pi.getSettings?.()?.compaction;
  } catch {
    compaction = undefined;
  }
  if (!compaction) {
    const globalSettings = readJsonObject(join(agentDir, 'settings.json'));
    const projectSettings = ctx.cwd ? readJsonObject(join(ctx.cwd, '.pi', 'settings.json')) : undefined;
    const globalCompaction = globalSettings?.compaction;
    const projectCompaction = projectSettings?.compaction;
    if (globalCompaction || projectCompaction) {
      const mergedOverrides: Record<string, any> = {};
      for (const source of [globalCompaction?.modelOverrides, projectCompaction?.modelOverrides]) {
        if (!source || typeof source !== 'object' || Array.isArray(source)) continue;
        for (const [key, entry] of Object.entries(source)) {
          if (entry && typeof entry === 'object' && !Array.isArray(entry)) {
            mergedOverrides[key] = { ...(mergedOverrides[key] ?? {}), ...entry };
          }
        }
      }
      compaction = {
        ...(globalCompaction && typeof globalCompaction === 'object' ? globalCompaction : {}),
        ...(projectCompaction && typeof projectCompaction === 'object' ? projectCompaction : {}),
        modelOverrides: mergedOverrides,
      };
    }
  }
  if (!compaction || compaction.enabled === false) return defaultReserve;
  const modelKey = model?.provider && model?.id ? `${model.provider}/${model.id}` : undefined;
  const override = modelKey ? finiteNonNegative(compaction.modelOverrides?.[modelKey]?.reserveTokens) : undefined;
  const ordinary = finiteNonNegative(compaction.reserveTokens);
  const configured = override ?? ordinary;
  if (configured === undefined) return defaultReserve;
  const maxReserve = Math.max(0, window - Math.min(1024, Math.floor(window / 2)));
  return Math.min(configured, maxReserve);
}

export function resolvePiAgentDir(configured?: string, envDir = process.env.PI_CODING_AGENT_DIR): string {
  if (configured?.trim()) return configured.trim();
  const raw = envDir?.trim();
  if (!raw) return join(homedir(), '.pi', 'agent');
  if (raw === '~') return homedir();
  if (raw.startsWith('~/') || raw.startsWith('~\\')) return join(homedir(), raw.slice(2));
  return raw;
}

export function createPiExtension(options: PiOptions = {}) {
  return (pi: Host) => {
    const fallback = randomUUID();
    const agentDir = resolvePiAgentDir(options.agentDir);
    const file = join(agentDir, 'penro-loop.json');
    let prefs = defaults;
    try { prefs = loadPreferences(file); } catch { /* Never block session startup on UI settings. */ }
    let pendingCompaction:
      | {
          core: PenroLoop;
          session: string;
          preBranch: string[];
          pathVerified: boolean;
          kept: string;
          prefixIds: string[];
          retainedIds: string[];
          retainedEntries: { id: string; keys: string[] }[];
        }
      | undefined;
    const fallbackState: FallbackState = { nonce: randomUUID().slice(0, 12) };
    let nativeRetry: { core: PiSession; saved: NonNullable<Parameters<PiSession['nativeCompacted']>[0]> } | undefined;
    let active: PiSession | undefined, identity = '', run: PiRun | undefined;
    const pendingUsers = new Set<AgentMessage>();
    let userStarted = false;
    let sampled = new WeakSet<AgentMessage>();
    let fallbackUser = false;
    let lastFailure = '';
    let panel = false;
    let noticeKind: NoticeKind = '';
    let action = '';
    function refresh(ctx: Host, core: PenroLoop, window = ctx.model?.contextWindow ?? 128000) {
      const ui = ctx.ui;
      if (!ui?.setStatus && !(panel && ui?.setWidget)) return;
      const stats = core.status();
      const title = `Penro[${core.preset}]`;
      const input = `${tokens(stats.input ?? 0)}/${tokens(window)}`;
      const peak = stats.peakInput !== undefined ? `(peak ${tokens(stats.peakInput)})` : '';
      const cachePct = stats.cacheHitRate !== undefined ? `cache ${Math.round(stats.cacheHitRate * 100)}%` : '';
      const offload = stats.bash_ingress_offload_count
        ? `offload ${stats.bash_ingress_offload_count} (-${tokens(stats.bash_ingress_saved_tokens)})`
        : 'offload 0';
      const nativeLabel = stats.native_compaction_count > 0
        ? `⚠ native ${stats.native_compaction_count}`
        : 'native 0';
      const tau = stats.policy_tau.toFixed(1);
      const ready = stats.input === undefined && !stats.compaction_count && !stats.bash_ingress_offload_count;
      ui.setStatus?.('penro-loop', footer(prefs, {
        preset: '[' + core.preset + ']', input, peak, saved: 'saved ' + tokens(stats.savedTokens),
        cache: cachePct, compact: 'compact ' + stats.local_compaction_count,
        native: nativeLabel, offload: 'offload ' + stats.bash_ingress_offload_count,
      }, ready, noticeKind));
      if (!panel || !ui.setWidget) return;
      const nodes = core.view();
      const summaries = nodes.filter((node) => node.text !== undefined).length;
      const logical =
        stats.logicalInput !== undefined
          ? ` · logical ~${tokens(stats.logicalInput)} (saved ${tokens(stats.savedTokens)})`
          : ` · saved ${tokens(stats.savedTokens)}`;
      const peakPart = stats.peakInput !== undefined ? ` · peak ${tokens(stats.peakInput)}` : '';
      ui.setWidget('penro-loop', [
        `${title} · active ${input}${peakPart}${logical}${cachePct ? ' · ' + cachePct : ''}`,
        `compact ${stats.local_compaction_count} (append ${stats.append_count} · fold ${stats.fold_count} · del ${stats.delete_count}) · ${nativeLabel} · summaries ${summaries} · nodes ${nodes.length} · ${offload}`,
        `τ=${tau} · offload_q=${stats.offload_q} · miss=${stats.archive_miss_count} · reread=${stats.offload_reread_count} · reqs ${stats.requests}` +
          (action ? ' · ' + action : ''),
      ]);
    }
    function modelSettingsFor(ctx: Host, model = ctx.model) {
      const window = model?.contextWindow ?? 128000;
      const agentDir = resolvePiAgentDir(options.agentDir);
      const reserve = resolvePiReserveTokens(window, options, pi, ctx, agentDir, model);
      return {
        agentDir,
        settings: {
          model: model?.id ?? options.model,
          cost: model?.cost ?? options.cost,
          usableWindow: options.usableWindow ?? Math.max(1, window - reserve),
        },
      };
    }
    function coreFor(ctx: Host, start?: Host) {
      const session =
        ctx.sessionManager?.getSessionId?.() ?? ctx.sessionManager?.getHeader?.()?.id ?? fallback;
      const { agentDir, settings } = modelSettingsFor(ctx);
      const dirFor = (id: string) =>
        sessionDirectory(
          agentDir,
          id,
          options.storageRoot,
        );
      const directory = dirFor(session);
      if (!active || identity !== directory) {
        const workspace = ctx.cwd ?? process.cwd();
        if (
          start?.reason === 'fork' &&
          start.previousSessionFile &&
          !existsSync(join(directory, 'history.jsonl'))
        ) {
          const parent = previousSession(start.previousSessionFile);
          const snap = snapshot(ctx);
          if (parent && snap && existsSync(join(dirFor(parent), 'history.jsonl'))) {
            const source = new PenroLoop({
              ...settings,
              preset: options.preset,
              tokenEstimator: options.tokenEstimator,
              session: parent,
              directory: dirFor(parent),
              workspace,
              workspaceLink: false,
            });
            source.setHostContext({ strict: true, scope: snap.scope });
            const built = prepareHostRecords(snap, source);
            source.forkFromHost({
              session,
              directory,
              messages: built.records,
              host: { strict: true, scope: snap.scope },
              consumed: built.receipts,
            });
          }
        }
        if (active) endRun(active, 'Session changed before a confirmed successor request.');
        active = new PiSession({ ...options, session, directory, workspace, ...settings });
        identity = directory;
        noticeKind = '';
        action = '';
        lastFailure = '';
        sampled = new WeakSet();
        pendingCompaction = undefined;
        nativeRetry = undefined;
        fallbackState.current = undefined;
        options.onCore?.(active);
        for (const { intent, status, reason } of active.hostedEntries('pi')) {
          if (status === 'prepared' || status === 'ready')
            stop(active, intent.id, 'Interrupted before the host boundary was confirmed.');
          else lastFailure = status === 'stopped' ? reason ?? '' : '';
        }
      } else active.updateModel(settings);
      return active;
    }
    function on(name: string, fn: (e: Host, ctx: Host) => unknown) {
      try {
        pi.on(name, fn);
      } catch (error) {
        if (!['agent_start', 'agent_settled', 'message_start', 'message_end', 'turn_start', 'turn_end', 'model_select', 'session_shutdown', 'session_tree', 'session_compact_failed'].includes(name)) throw error;
      }
    }
    function stop(core: PiSession, id: string, reason: string) {
      lastFailure = reason;
      try { core.stopHosted(id, reason); } catch {}
    }
    function endRun(core: PiSession, reason: string) {
      if (run?.replacement) stop(core, run.replacement.intent.id, run.replacement.failure ?? reason);
      run = undefined;
      pendingUsers.clear();
      userStarted = false;
      fallbackUser = false;
    }
    function takeUsers(snap: Snapshot) {
      let delivered = 0;
      if (snap.entries) {
        if (pendingUsers.size) for (const row of snap.entries) {
          if (row.sourceEntry.type === 'message' && row.messages[0]?.role === 'user' && pendingUsers.delete(row.sourceEntry.message))
            delivered++;
        }
      } else {
        if (pendingUsers.size) for (const message of snap.messages)
          if (message.role === 'user' && pendingUsers.delete(message)) delivered++;
        if (!delivered && fallbackUser) delivered = 1;
      }
      fallbackUser = false;
      return delivered;
    }
    function sample(core: PiSession, message: AgentMessage | undefined) {
      if (!message || message.role !== 'assistant' ||
          (run ? run.sampledTurn === run.turn : sampled.has(message))) return;
      if (observe(core, message)) {
        sampled.add(message);
        if (run) run.sampledTurn = run.turn;
      }
    }
    function recordBoundary(event: Host, ctx: Host, core: PiSession) {
      if (event.message?.role !== 'assistant') return;
      const assistant = event.messageEntryId;
      if (run && typeof assistant === 'string') {
        if (run.turns.has(assistant)) return;
        run.turns.add(assistant);
      }
      sample(core, storedMessage(ctx, assistant) ?? event.message);
      if (!run || !run.drafts.size && !run.replacement) return;
      const results = new Map<string, { id: string; message: AgentMessage } | null>();
      const boundaryAssistant = storedMessage(ctx, assistant);
      const calls = new Map<string, string | null>();
      for (const block of boundaryAssistant?.role === 'assistant' ? blocks(boundaryAssistant) : []) {
        if (block.type === 'toolCall') calls.set(block.id, calls.has(block.id) ? null : block.name);
      }
      const ids = Array.isArray(event.toolResultEntryIds) ? event.toolResultEntryIds : [];
      for (const id of ids) {
        const message = storedMessage(ctx, id);
        if (message?.role !== 'toolResult' || !calls.get(message.toolCallId)) continue;
        results.set(message.toolCallId, results.has(message.toolCallId) ? null : { id, message });
      }
      const trial = run.replacement;
      if (trial && trial.turn === run.turn && !trial.result && !trial.failure) {
        const found = results.get(trial.intent.callId);
        if (event.outcome !== 'completed' || trial.signal?.aborted || ctx.signal?.aborted)
          trial.failure = 'The originating tool turn was interrupted.';
        else if (assistant !== trial.assistant || !replaceCall(boundaryAssistant, trial.intent.callId) || !found || ids.length !== 1)
          trial.failure = 'The final tool result could not be matched to its call.';
        else if (found.message.isError === true) trial.failure = 'The host recorded a tool error; the replacement was not applied.';
        else if (matchesReplacement(found.message, trial)) trial.result = found.id;
        else trial.failure = 'The host changed the prepared tool result.';
      }
      if (event.outcome === 'completed' && typeof assistant === 'string' && !ctx.signal?.aborted) {
        for (const [call, preview] of run.drafts) {
          const found = results.get(call);
          if (found && calls.get(call) === preview.toolName)
            run.previews.push({ assistant, result: found.id, call, preview });
        }
      }
      run.drafts.clear();
    }
    function verifyPreviews(snap: Snapshot, ctx: Host, core: PiSession, safe: boolean) {
      if (!run?.previews.length) return;
      const proofs = run.previews.splice(0);
      if (!safe || ctx.signal?.aborted || !snap.hostProjection || !snap.pathVerified) return;
      const slots = new Map(snap.entries?.map((row, index) => [row.sourceEntry.id, { index, messages: row.messages }]));
      const activeCalls = new Map<string, Map<string, string | null>>();
      for (const { assistant, result, call, preview } of proofs) {
        if (preview.signal?.aborted || !preview.executed || preview.executed.isError !== false ||
            !isDeepStrictEqual(preview.executed.result.structuredContent, preview.structuredContent)) continue;
        const source = slots.get(assistant), projected = slots.get(result);
        if (source?.messages.length !== 1 || source.messages[0].role !== 'assistant' ||
            projected?.messages.length !== 1 || projected.index <= source.index) continue;
        let calls = activeCalls.get(assistant);
        if (!calls) {
          calls = new Map();
          for (const block of blocks(source.messages[0])) {
            if (block.type === 'toolCall') calls.set(block.id, calls.has(block.id) ? null : block.name);
          }
          activeCalls.set(assistant, calls);
        }
        if (calls.get(call) !== preview.toolName) continue;
        const matches = (m?: AgentMessage) => m?.role === 'toolResult' && m.isError === false &&
          m.toolName === preview.toolName && m.toolCallId === call && isDeepStrictEqual(m.content, preview.content) &&
          (m.structuredContent === undefined || isDeepStrictEqual(m.structuredContent, preview.structuredContent));
        if (!matches(projected.messages[0]) || !matches(storedMessage(ctx, result))) continue;
        try {
          if (core.acceptToolPreview('pi:' + assistant + ':' + result, preview.saved))
            action = `Offloaded ${tokens(preview.saved.savedTokens)} tokens`;
        } catch {
          action = 'Offload preview saved; accounting unavailable';
        }
      }
    }
    function settleReplacement(snap: Snapshot, ctx: Host, core: PiSession, safe: boolean) {
      const trial = run?.replacement;
      if (!run || !trial || trial.turn >= run.turn) return false;
      run.replacement = undefined;
      const fail = (reason: string) => { stop(core, trial.intent.id, reason); return false; };
      if (trial.failure) return fail(trial.failure);
      if (trial.signal?.aborted || ctx.signal?.aborted) return fail('The successor request was cancelled.');
      if (!safe || run.turn !== trial.turn + 1 || !snap.hostProjection || !snap.pathVerified || !snap.entries ||
          ctx.sessionManager?.getSessionFile?.() !== trial.file)
        return fail('The successor request did not match the host projection.');
      if (!trial.result || !matchesReplacement(storedMessage(ctx, trial.result), trial))
        return fail('The host did not confirm the final tool result.');
      const at = snap.entries.findIndex((row) => row.sourceEntry.id === trial.assistant);
      const atResult = snap.entries.findIndex((row) => row.sourceEntry.id === trial.result);
      const assistant = snap.entries[at]?.messages;
      const result = snap.entries[atResult]?.messages;
      if (at < 0 || atResult <= at || assistant?.length !== 1 || result?.length !== 1 ||
          !replaceCall(assistant[0], trial.intent.callId) || !isDeepStrictEqual(assistant[0], storedMessage(ctx, trial.assistant)) ||
          !matchesReplacement(result[0], trial))
        return fail('The final call or its result was changed or removed from the active context.');
      try {
        const prepared = core.previewHosted(trial.intent.id, trial.result + ':0', trial.result);
        core.stageHosted(prepared);
        const committed = core.commitHosted(prepared.id);
        action = committed.receipt.replace(/\s+/g, ' ').slice(0, 40);
        lastFailure = '';
        return true;
      } catch (error) {
        return fail('Replacement was not committed: ' + (error instanceof Error ? error.message : String(error)));
      }
    }
    let unregister: (() => void) | undefined;
    const disposeStarline = () => {
      try { unregister?.(); } catch { /* Optional third-party pill cleanup must never block session lifecycle. */ }
      unregister = undefined;
    };
    on('session_start', (event, ctx) => {
      const core = coreFor(ctx, event);
      endRun(core, 'The session was opened before a confirmed successor request.');
      const snap = snapshot(ctx);
      if (snap) {
        exchangeDetailed(snap, core, { fallback: fallbackState });
        notifyDegraded(ctx, core);
      }
      refresh(ctx, core);
      disposeStarline();
      try {
        unregister = starline(ctx)?.register?.('penro-loop', (payload: Host) => {
          try {
            const current = payload?.ctx;
            if (current) return openSettings(current, coreFor(current), payload?.pill);
          } catch { /* Optional third-party pill click handler must never crash host. */ }
        });
      } catch {
        unregister = undefined;
      }
    });
    on('model_select', (event, ctx) => {
      // A model selection can precede session_start, which owns fork initialization.
      if (active) {
        const selected = event.model ?? ctx.model;
        if (selected) active.updateModel(modelSettingsFor(ctx, selected).settings);
        refresh(ctx, active, selected?.contextWindow);
      }
    });
    on('session_shutdown', (_, ctx) => {
      if (active) endRun(active, 'The session closed before a confirmed successor request.');
      disposeStarline();
      panel = false;
      ctx.ui?.setStatus?.('penro-loop', undefined);
      ctx.ui?.setWidget?.('penro-loop', undefined);
    });
    on('before_agent_start', (event, ctx) => {
      const core = coreFor(ctx);
      endRun(core, 'A new run began before a confirmed successor request.');
      fallbackUser = event.messageType !== 'custom';
      const instructions =
        contextInstructions(core.archive) + (core.fidelityContract ? '\n' + core.fidelityContract : '');
      const options = event.systemPromptOptions;
      if (options && typeof options === 'object' && options.sections && typeof options.sections === 'object') {
        options.sections['penro-loop'] = instructions;
        return;
      }
      return { systemPrompt: withContextInstructions(event.systemPrompt, instructions) };
    });
    on('agent_start', (_, ctx) => {
      coreFor(ctx);
      run ??= { turn: 0, turns: new Set(), drafts: new Map(), previews: [] };
    });
    on('turn_start', (_, ctx) => {
      coreFor(ctx);
      if (run) run.turn++;
    });
    on('context', (event, ctx) => {
      const core = coreFor(ctx);
      const request: AgentMessage[] | undefined = Array.isArray(event.messages) ? event.messages : undefined;
      const snap = snapshot(ctx) ?? { messages: request ?? [] };
      retryNative(snap, core);
      const wasPending = Boolean(run?.replacement);
      const view = exchangeDetailed(snap, core, {
        request, aligned: !request || matchesRequest(snap, request), fallback: fallbackState,
        afterSync(safe) {
          verifyPreviews(snap, ctx, core, safe);
          return settleReplacement(snap, ctx, core, Boolean(safe && request));
        },
      });
      if (run && request && !ctx.signal?.aborted) run.requestTurn = run.turn;
      core.resetUserTurns(takeUsers(snap));
      notifyDegraded(ctx, core);
      if (!view.aligned || ctx.signal?.aborted) return { messages: request ?? snap.messages };
      const transient = core.buildTransientNotice();
      noticeKind = classifyNoticeKind(transient);
      if (wasPending && !run?.replacement && lastFailure && !lastFailure.startsWith('The host recorded a tool error'))
        view.messages.push({ role: 'user', content: 'Penro replacement not applied: ' + lastFailure, timestamp: 0 });
      if (transient) view.messages.push({ role: 'user', content: transient, timestamp: 0 });
      refresh(ctx, core);
      return { messages: view.messages };
    });
    on('session_tree', (_, ctx) => {
      const core = coreFor(ctx);
      endRun(core, 'The active branch changed before a confirmed successor request.');
      pendingCompaction = undefined;
      nativeRetry = undefined;
      noticeKind = '';
      action = '';
      const snap = snapshot(ctx);
      if (snap) {
        exchangeDetailed(snap, core, { fallback: fallbackState });
        notifyDegraded(ctx, core);
      }
      refresh(ctx, core);
    });
    on('message_start', (e, ctx) => {
      if (e.message?.role !== 'user') return;
      coreFor(ctx);
      pendingUsers.add(e.message);
      userStarted = true;
    });
    on('message_end', (e, ctx) => {
      const core = coreFor(ctx);
      if (e.message?.role === 'user') {
        if (!userStarted) pendingUsers.add(e.message);
        userStarted = false;
      } else sample(core, e.message);
      refresh(ctx, core);
    });
    on('turn_end', (e, ctx) => {
      const core = coreFor(ctx);
      recordBoundary(e, ctx, core);
      noticeKind = '';
      refresh(ctx, core);
    });
    on('tool_result', (e, ctx) => {
      if (e.parentToolCallId || ctx.signal?.aborted || e.isError) return;
      const parts = blocks(e);
      const text = parts.filter((b) => b.type === 'text').map((b) => b.text).join('\n');
      if (!text) return;
      const core = coreFor(ctx);
      let saved: ToolPreview | undefined;
      try {
        saved = core.prepareToolPreview({ toolName: e.toolName, path: e.input?.path,
          command: e.input?.command, isError: e.isError, text });
      } catch {
        return;
      }
      if (!saved) return;
      const content = [{ type: 'text', text: saved.preview }, ...parts.filter((b) => b.type !== 'text')];
      if (run && typeof e.toolCallId === 'string') run.drafts.set(e.toolCallId, {
        saved, content: structuredClone(content), structuredContent: structuredClone(e.structuredContent),
        toolName: e.toolName, signal: ctx.signal,
      });
      return { content, ...(e.structuredContent !== undefined ? { structuredContent: e.structuredContent } : {}) };
    });
    on('tool_execution_end', (e) => {
      const preview = run?.drafts.get(e.toolCallId);
      if (preview && e.toolName === preview.toolName)
        preview.executed = preview.executed !== undefined || !e.result ? null : { result: e.result, isError: e.isError };
    });
    on('session_before_compact', (e, ctx) => {
      pendingCompaction = undefined;
      const snap = snapshot(ctx);
      if (!snap?.messages.length) return;
      const core = coreFor(ctx);
      const { messages, receipts, aligned } = exchangeDetailed(snap, core, { fallback: fallbackState });
      verifyPreviews(snap, ctx, core, aligned);
      if (snap.entries) core.resetUserTurns(takeUsers(snap));
      notifyDegraded(ctx, core);
      const window = ctx.model?.contextWindow ?? 128000;
      const kept = e.preparation?.firstKeptEntryId;
      const session = ctx.sessionManager?.getSessionId?.() ?? ctx.sessionManager?.getHeader?.()?.id ?? fallback;
      if (kept && snap.entries && snap.scope) {
        const index = snap.entries.findIndex((row) => row.sourceEntry?.id === kept);
        if (index >= 0) {
          const prefixIds: string[] = [];
          const retainedIds: string[] = [];
          snap.entries.forEach((row, rowIndex) => {
            row.messages.forEach((message, i) => {
              if (message?.role === 'system') return;
              const id = row.sourceEntry.id + ':' + i;
              if (rowIndex < index) prefixIds.push(id);
              else retainedIds.push(id);
            });
          });
          pendingCompaction = {
            core,
            session,
            preBranch: [...snap.scope.branch],
            pathVerified: snap.pathVerified === true,
            kept,
            prefixIds,
            retainedIds,
            retainedEntries: snap.entries
              .slice(index)
              .map((row) => ({
                id: row.sourceEntry.id,
                keys: row.messages
                  .filter((message) => message?.role !== 'system')
                  .map((message) => JSON.stringify(message)),
              }))
              .filter((row) => row.keys.length > 0),
          };
        }
      }
      if (e.reason !== 'threshold') return;
      if (
        (deferStaleThreshold(e, receipts) && hasRoom(messages, window, options.tokenEstimator)) ||
        phantomLengthThreshold(messages, window, options.tokenEstimator)
      ) {
        pendingCompaction = undefined;
        return { cancel: true };
      }
    });
    on('session_compact_failed', () => {
      pendingCompaction = undefined;
    });
    function retryNative(snap: Snapshot, core: PiSession) {
      const retry = nativeRetry;
      if (!retry || retry.core !== core || snap.entries?.[0]?.sourceEntry.id !== retry.saved.checkpointId) return;
      try {
        core.nativeCompacted(retry.saved);
        action = 'Native compaction';
        nativeRetry = undefined;
      } catch {
        action = 'Native compaction recorded by host; archive settlement pending';
      }
    }
    on('session_compact', (event, ctx) => {
      const core = coreFor(ctx);
      const pending = pendingCompaction;
      pendingCompaction = undefined;
      const snap = snapshot(ctx);
      const row = snap?.entries?.[0];
      const saved = row?.sourceEntry;
      const hint = event.compactionEntry;
      if (!snap || !row || !snap.pathVerified || !saved || saved.type !== 'compaction' ||
          typeof saved.summary !== 'string' || saved.summary !== hint?.summary) {
        noticeKind = '';
        refresh(ctx, core);
        return;
      }
      const sameSession = pending?.core === core && pending.session ===
        (ctx.sessionManager?.getSessionId?.() ?? ctx.sessionManager?.getHeader?.()?.id ?? fallback);
      const pre = pending?.preBranch;
      const post = snap.scope?.branch;
      const appended = Boolean(sameSession && pending?.pathVerified && pre && post && post.length === pre.length + 1 &&
        pre.every((id, index) => post[index] === id) && post.at(-1) === saved.id);
      if (!appended && hint.id !== saved.id) return;
      const matchingSlots = row.messages.flatMap((m, i) => m.role === 'compactionSummary' && m.summary === saved.summary ? [i] : []);
      if (matchingSlots.length !== 1) return;
      if (nativeRetry?.saved.checkpointId !== saved.id) {
        const tail = snap.entries!.slice(1).map((entry) => ({
          id: entry.sourceEntry.id,
          keys: entry.messages.filter((m) => m.role !== 'system').map((m) => JSON.stringify(m)),
        })).filter((entry) => entry.keys.length > 0);
        const bind = appended && pending && saved.firstKeptEntryId === pending.kept &&
          isDeepStrictEqual(tail, pending.retainedEntries);
        nativeRetry = { core, saved: {
          key: saved.id + ':' + matchingSlots[0], summary: saved.summary, checkpointId: saved.id,
          prefixIds: bind ? pending.prefixIds : [],
          ...(bind ? { retainedIds: pending.retainedIds, branch: saved.id } : {}),
        } };
      }
      const before = core.status().native_compaction_count;
      retryNative(snap, core);
      if (!nativeRetry) exchangeDetailed(snap, core, { fallback: fallbackState });
      notifyDegraded(ctx, core);
      noticeKind = '';
      const count = core.status().native_compaction_count;
      if (count > before)
        ctx.ui?.notify?.(`Penro Loop: host native compaction ran (#${count}); worth checking /penro status.`, 'info');
      refresh(ctx, core);
    });
    on('agent_settled', (event, ctx) => {
      const core = coreFor(ctx);
      const snap = snapshot(ctx);
      if (snap) {
        retryNative(snap, core);
        const view = exchangeDetailed(snap, core, { fallback: fallbackState });
        verifyPreviews(snap, ctx, core, view.aligned && event.aborted !== true);
        if (snap.entries) core.resetUserTurns(takeUsers(snap));
      }
      endRun(core, event.aborted ? 'The run was cancelled.' : 'No confirmed successor request was sent.');
      notifyDegraded(ctx, core);
      noticeKind = '';
      refresh(ctx, core);
    });
    async function openSettings(ctx: Host, core: PenroLoop, anchor?: unknown) {
      try {
        const warning = await settings(ctx, file, core, next => {
          prefs = next;
          refresh(ctx, core);
        }, anchor);
        if (warning) ctx.ui?.notify?.(warning, 'warning');
        return warning;
      } catch {
        ctx.ui?.notify?.('Could not read or save Penro settings: ' + file, 'error');
      }
    }
    pi.registerCommand?.('penro', {
      description: 'Penro Loop status, settings, panel on|off or preset latest|paper-v1|experimental',
      handler: async (args: string, ctx: Host) => {
        const cmd = args.trim();
        const core = coreFor(ctx);
        let message = 'Usage: /penro status | /penro settings | /penro panel on|off | /penro preset latest|paper-v1|experimental';
        const value = cmd.split(/\s+/)[1];
        if (!cmd || cmd === 'status') message = 'Penro Loop ' + JSON.stringify({ ...core.status(),
          ...(lastFailure ? { lastReplacementFailure: lastFailure } : {}),
        });
        else if (cmd === 'settings') return openSettings(ctx, core);
        else if (/^(panel|widget)\s+(on|off)$/.test(cmd)) {
          panel = value === 'on';
          if (!panel) ctx.ui?.setWidget?.('penro-loop', undefined);
          refresh(ctx, core);
          message = 'Penro Loop panel ' + value;
        } else if (/^preset\s+\S+$/.test(cmd) &&
          (value === 'latest' || value === 'paper-v1' || value === 'vnext' || value === 'experimental')) {
          core.setPreset(value);
          refresh(ctx, core);
          message = 'Penro Loop preset ' + core.preset + ' active';
        }
        ctx.ui?.notify?.(message, 'info');
        return message;
      },
    });
    pi.registerTool({
      name: 'penro_context',
      label: 'Penro Loop',
      description: tool.description,
      promptSnippet: 'Find or condense complete context groups',
      parameters: tool.schema,
      executionMode: 'sequential',
      async execute(callId: string, args: Host, signal: AbortSignal | undefined, _update: unknown, ctx: Host) {
        const parsed = parsePenroContextArgs(args);
        const actionName = parsed.action;
        const core = coreFor(ctx);
        const snap = snapshot(ctx);
        const view = snap && exchangeDetailed(snap, core, { fallback: fallbackState });
        notifyDegraded(ctx, core);
        if (actionName === 'find') {
          const self = core.view().find((n) => n.messages?.some((m) => m.calls?.includes(callId)));
          const text = `self_id: ${self?.id ?? 'unavailable'}\n${formatHits(core.find(parsed.queries as string[])) || 'No matching current groups. Try a shorter case-sensitive literal from a completed group.'}`;
          return { content: [{ type: 'text', text }], details: { status: 'context_lookup', self_id: self?.id } };
        }
        if (signal?.aborted || ctx.signal?.aborted) throw Error('Replacement was cancelled. Context unchanged.');
        const file = ctx.sessionManager?.getSessionFile?.();
        if (!run || run.turn < 1 || run.requestTurn !== run.turn || !view?.aligned || !snap?.hostProjection ||
            !snap.pathVerified || typeof file !== 'string' || !file || !existsSync(file))
          throw Error('This Pi session cannot verify a final tool result. Use a persisted session with turn boundaries; find is still available.');
        if (run.replacement) throw Error('Another replacement is awaiting the host boundary. Context unchanged.');
        const row = snap.entries?.findLast((entry) => entry.messages.length === 1 && replaceCall(entry.messages[0], callId, args));
        const assistant = row?.sourceEntry?.id;
        if (typeof assistant !== 'string' || !replaceCall(storedMessage(ctx, assistant), callId, args))
          throw Error('Replacement must be the current top-level assistant call. Context unchanged.');
        const intent = core.prepareHosted(parsed.changes as Replacement[], { host: 'pi', callId, assistant: assistant + ':0' });
        run.replacement = { intent, file, assistant, turn: run.turn, signal: signal ?? ctx.signal };
        return { content: [{ type: 'text', text: intent.text }], details: { status: 'prepared', id: intent.id } };
      },
    });
  };
}
export default createPiExtension();
