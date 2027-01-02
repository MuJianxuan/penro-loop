import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import {
  sessionDirectory,
  type PenroLoop,
  type ContentBlock,
  type HostOptions,
  type Message,
  type MessageContent,
  type Node,
} from '../src/spi.ts';
import type { Preset } from '../src/presets.ts';
import type { LegacyReceiptBatch } from '../src/runtime.ts';
import { summaryMessage, receiptMessage, contextInstructions } from '../src/prompts.ts';
import { formatHits } from '../src/lookup.ts';
import { parsePenroContextArgs, tool } from '../src/tool.ts';
import type { Replacement } from '../src/archive.ts';
import { classifyNoticeKind, type NoticeKind } from '../src/context-map.ts';
import { textBlocks } from '../src/content.ts';
import { ManagedPenroLoop, type HostedEntry, type HostedIntent, type HostedPreview } from '../src/managed.ts';
import type { ToolPreview } from '../src/offload.ts';
import {
  applyBatch, backend, batchMatches, blocks as dshBlocks, fact, foldSurface, headerFact, message as makeUserMessage,
  offset, own, preparedResult, readDisk, readSpan, same, verifyLog, writerAt, writerResult,
  type BatchEvidence, type BatchInput, type Host, type Writer,
} from './dsh-hosted.ts';

class DshPenroLoop extends ManagedPenroLoop {
  deliveredUserInput() { this.engine.userTurn(); }
  noteDshIssue(key: string, reason: string) { this.runtime.reportDegraded(key, reason); }
  hasLegacyNativeKey(key: string) { return this.runtime.hasNativeKey(key); }
  legacyReceiptBatches() { return this.runtime.legacyReceiptBatches(); }
}

export type DshOptions = HostOptions & {
  dshHome?: string;
  storageRoot?: string;
  reserveTokens?: number;
  /** Set false to disable Penro ingress offloading (e.g. when relying solely on dsh-spill-policy). */
  offload?: boolean;
  /** Prompt section order for ctx.systemPrompt.section(); defaults to 200. */
  promptOrder?: number;
  onCore?: (core: PenroLoop, sessionId: string) => void;
};

interface PendingEdit {
  startSeq: number;
  endSeq: number;
  replacement: string | null;
  insertAfter?: boolean;
  summaryNode?: Node;
}

interface PendingSurfaceCommit {
  callId: string;
  edits: PendingEdit[];
  receipt: string;
}

interface PersistedTelemetry {
  localCompactions: number;
  nativeCompactions: number;
  appendCount: number;
  foldCount: number;
  deleteCount: number;
  savedTokens: number;
  offloadCount: number;
  offloadSavedTokens: number;
}

interface PersistedDshState {
  frozen: boolean;
  preset?: Preset;
  pendingCommit?: PendingSurfaceCommit;
  telemetry?: PersistedTelemetry;
  issue?: string;
}

interface PendingReplace {
  intent: HostedIntent;
  writer: Writer;
  agent: Host;
  signal: AbortSignal;
  result?: Host;
  ambiguous?: boolean;
  next?: { turn: number; step: number; signal: AbortSignal };
}

interface PendingPreview {
  writer: Writer;
  agent: Host;
  signal: AbortSignal;
  content: Host[];
  saved: ToolPreview;
}

interface SessionState {
  core: DshPenroLoop;
  session: Host;
  agent?: Host;
  directory: string;
  frozen: boolean;
  preset?: Preset;
  window: number;
  usableWindow?: number;
  model?: string;
  noticeKind: NoticeKind;
  lastAction: string;
  diagnostic?: string;
  newDiagnostic?: string;
  blocked: Set<string>;
  nodeCount: number;
  summaryCount: number;
  persistedTelemetry: PersistedTelemetry;
  seqByMessageId: Map<string, number>;
  messageIdBySeq: Map<number, string>;
  emptySlots: Set<number>;
  trusted: Map<number, Host>;
  nativeEvents: Map<number, Host>;
  nativePending: Map<number, Host>;
  nativeTrusted: Map<number, { message: Host; key: string }>;
  legacyNativeKeys: Set<string>;
  previews: Map<number, PendingPreview>;
  feed: Map<number, Host>;
  cursor: number;
  usageSeqs: Set<number>;
  step?: Host;
  assistant?: Host;
  calls: Map<string, Host | null>;
  pending?: PendingReplace;
  legacyPending?: PendingSurfaceCommit;
  persistedIssue?: string;
  lastNoticeSeq?: number;
  hydrated: boolean;
  hydrating?: Promise<void>;
  resumed?: boolean;
}

const PLUGIN_SOURCE_KIND = 'penro-loop';
const STATE_FILE = 'dsh-state.json';

function emptyTelemetry(): PersistedTelemetry {
  return {
    localCompactions: 0,
    nativeCompactions: 0,
    appendCount: 0,
    foldCount: 0,
    deleteCount: 0,
    savedTokens: 0,
    offloadCount: 0,
    offloadSavedTokens: 0,
  };
}

function normalizePreset(value: unknown): Preset | undefined {
  if (value === 'latest' || value === 'vnext') return 'latest';
  if (value === 'paper-v1' || value === 'experimental') return value;
  return undefined;
}

function resolveDshHome(override?: string): string {
  const fromOverride = typeof override === 'string' ? override.trim() : '';
  if (fromOverride) return fromOverride;
  const fromEnv = typeof process.env.DSH_HOME === 'string' ? process.env.DSH_HOME.trim() : '';
  if (fromEnv) return fromEnv;
  return join(homedir(), '.dsh');
}

function isSafeSessionId(sessionId: string): boolean {
  if (!sessionId || sessionId.length > 200) return false;
  if (sessionId === '.' || sessionId === '..') return false;
  if (/[\\/\0:]/.test(sessionId)) return false;
  return true;
}

function safeParseJson(raw: unknown): unknown {
  if (typeof raw !== 'string') return raw;
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

function isPenroNotice(message: Host): boolean {
  return (
    message?.source?.kind === PLUGIN_SOURCE_KIND &&
    message?.source?.form === 'notice' &&
    message?.source?.isReceipt !== true &&
    message?.source?.isDeleted !== true
  );
}

function isPenroDeleted(message: Host): boolean {
  return message?.source?.kind === PLUGIN_SOURCE_KIND && message?.source?.isDeleted === true;
}

const PROTECTED_HOST_SOURCE_KINDS = new Set([
  'agent-instructions',
  'runtime-context',
  'skill-catalog',
]);
const PROTECTED_HOST_FORMS = new Set(['instructions', 'catalog', 'snapshot']);

/**
 * Host-managed durable context messages (system/developer updates, AGENTS.md,
 * runtime-context, skill catalog) that must stay out of replaceable spans.
 */
function isProtectedHostContext(message: Host): boolean {
  if (!message || typeof message !== 'object') return false;
  if (message.role === 'system' || message.role === 'developer') return true;
  if (message.role !== 'user') return false;
  const kind = message?.source?.kind;
  const form = message?.source?.form;
  if (kind === PLUGIN_SOURCE_KIND || kind === 'user' || kind === 'compaction' || kind === 'compact-checkpoint') {
    return false;
  }
  return PROTECTED_HOST_SOURCE_KINDS.has(kind) || PROTECTED_HOST_FORMS.has(form);
}

function isPenroSummary(message: Host): boolean {
  return message?.source?.kind === PLUGIN_SOURCE_KIND && typeof message?.source?.replacementId === 'string';
}

function isDshCompactionCheckpoint(message: Host): boolean {
  const kind = message?.source?.kind;
  return message?.role === 'user' && (kind === 'compact-checkpoint' || kind === 'compaction');
}

const DELETED_SOURCE = {
  kind: PLUGIN_SOURCE_KIND,
  form: 'notice',
  summary: 'Removed obsolete context span',
  isDeleted: true,
};

function makeDeletedTombstone(): Host {
  return makeUserMessage('<penro_deleted/>', { ...DELETED_SOURCE });
}

function readPersistedState(directory: string): PersistedDshState {
  const path = join(directory, STATE_FILE);
  if (!existsSync(path)) return { frozen: false };
  try {
    const parsed = JSON.parse(readFileSync(path, 'utf8')) as Host;
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw Error('Invalid state payload');
    const rawTelemetry = parsed?.telemetry;
    const telemetry: PersistedTelemetry | undefined =
      rawTelemetry && typeof rawTelemetry === 'object'
        ? {
            localCompactions: Number.isFinite(rawTelemetry.localCompactions) ? Math.max(0, rawTelemetry.localCompactions) : 0,
            nativeCompactions: Number.isFinite(rawTelemetry.nativeCompactions) ? Math.max(0, rawTelemetry.nativeCompactions) : 0,
            appendCount: Number.isFinite(rawTelemetry.appendCount) ? Math.max(0, rawTelemetry.appendCount) : 0,
            foldCount: Number.isFinite(rawTelemetry.foldCount) ? Math.max(0, rawTelemetry.foldCount) : 0,
            deleteCount: Number.isFinite(rawTelemetry.deleteCount) ? Math.max(0, rawTelemetry.deleteCount) : 0,
            savedTokens: Number.isFinite(rawTelemetry.savedTokens) ? Math.max(0, rawTelemetry.savedTokens) : 0,
            offloadCount: Number.isFinite(rawTelemetry.offloadCount) ? Math.max(0, rawTelemetry.offloadCount) : 0,
            offloadSavedTokens: Number.isFinite(rawTelemetry.offloadSavedTokens) ? Math.max(0, rawTelemetry.offloadSavedTokens) : 0,
          }
        : undefined;
    const pendingCommit: PendingSurfaceCommit | undefined =
      parsed.pendingCommit && typeof parsed.pendingCommit.callId === 'string' &&
      typeof parsed.pendingCommit.receipt === 'string' && Array.isArray(parsed.pendingCommit.edits) &&
      parsed.pendingCommit.edits.every((edit: Host) => edit && Number.isSafeInteger(edit.startSeq) && Number.isSafeInteger(edit.endSeq))
        ? parsed.pendingCommit : undefined;
    return {
      frozen: Boolean(parsed.frozen),
      preset: normalizePreset(parsed.preset),
      pendingCommit,
      telemetry,
      ...(parsed.pendingCommit != null && !pendingCommit ? { issue: 'Legacy DSH pending state is malformed; no surface edits were replayed.' } : {}),
    };
  } catch {
    return { frozen: false, issue: 'DSH state cache is unreadable; no legacy surface edits were replayed.' };
  }
}

function writePersistedState(directory: string, data: PersistedDshState): void {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const target = join(directory, STATE_FILE);
  const tmp = `${target}.${process.pid}.${randomUUID().slice(0, 8)}.tmp`;
  writeFileSync(tmp, JSON.stringify(data) + '\n', { mode: 0o600 });
  renameSync(tmp, target);
}

function buildPersistedPayload(state: SessionState): PersistedDshState {
  const live = state.core.legacyStatus();
  const base = state.persistedTelemetry;
  const telemetry: PersistedTelemetry = {
    localCompactions: base.localCompactions + live.local_compaction_count,
    nativeCompactions: base.nativeCompactions + live.native_compaction_count,
    appendCount: base.appendCount + live.append_count,
    foldCount: base.foldCount + live.fold_count,
    deleteCount: base.deleteCount + live.delete_count,
    savedTokens: base.savedTokens + live.savedTokens,
    offloadCount: base.offloadCount + live.bash_ingress_offload_count,
    offloadSavedTokens: base.offloadSavedTokens + live.bash_ingress_saved_tokens,
  };
  return {
    frozen: state.frozen,
    ...(state.preset ? { preset: state.preset } : {}),
    ...(state.legacyPending ? { pendingCommit: state.legacyPending } : {}),
    telemetry,
  };
}

function persistStateBestEffort(state: SessionState): void {
  if (state.persistedIssue) return;
  try {
    writePersistedState(state.directory, buildPersistedPayload(state));
  } catch {
    // Best-effort telemetry persistence must never crash an active agent turn.
  }
}

function extractMessageFromEvent(event: Host): Host | undefined {
  if (!event || typeof event !== 'object') return undefined;
  if (event.type === 'user/message') return event.data;
  if (
    event.type === 'system/message' ||
    event.type === 'developer/message' ||
    event.type === 'assistant/message' ||
    event.type === 'tool/result'
  ) {
    return event.data?.message;
  }
  return undefined;
}

function recordEventIndex(state: SessionState, event: Host): void {
  const msg = extractMessageFromEvent(event);
  if (msg?.id !== undefined && offset(event.seq)) {
    const id = String(msg.id);
    const previous = state.seqByMessageId.get(id);
    const rewrite = event.type === 'tool/result' && event.surfaceOp?.op === 'replace' &&
      previous === event.surfaceOp.startSeq && previous === event.surfaceOp.endSeq;
    state.seqByMessageId.set(id, previous === undefined || previous === event.seq || rewrite ? event.seq : -1);
    state.messageIdBySeq.set(event.seq, id);
    if (event.type === 'assistant/message' && dshBlocks(msg).length === 0) state.emptySlots.add(event.seq);
  }
}

/** Translate one DSH surface message into the canonical Penro Loop SPI Message. */
export function publicMessage(message: Host, core: PenroLoop, verified?: { replacement?: string; receipt?: boolean }): Message {
  const id = String(message.id);
  const blocks = dshBlocks(message);
  const content: MessageContent =
    typeof message.content === 'string'
      ? message.content
      : blocks.map((block): ContentBlock => {
          if (block.type === 'tool-call') {
            return {
              type: 'tool_call',
              name: String(block.name ?? ''),
              arguments: safeParseJson(block.arguments),
            };
          }
          if (block.type === 'reasoning') return { type: 'thinking', text: String(block.text ?? '') };
          if (block.type === 'text') return { type: 'text', text: String(block.text ?? '') };
          return block as ContentBlock;
        });

  const isAssistant = message.role === 'assistant';
  const calls = isAssistant
    ? blocks.filter((b) => b.type === 'tool-call').map((b) => String(b.id))
    : [];
  const callContents = isAssistant && calls.length
    ? Object.fromEntries(
        blocks
          .filter((b) => b.type === 'tool-call')
          .map((b) => [
            String(b.id),
            `${b.name} ${typeof b.arguments === 'string' ? b.arguments : JSON.stringify(b.arguments ?? {})}`,
          ]),
      )
    : undefined;
  const bodyContent =
    isAssistant && calls.length && blocks.some((b) => b.type !== 'tool-call' && b.type !== 'reasoning')
      ? JSON.stringify(blocks.filter((b) => b.type !== 'tool-call' && b.type !== 'reasoning'))
      : undefined;

  let replacement = verified?.replacement;
  if (!verified && isPenroSummary(message)) {
    const candidate = String(message.source.replacementId);
    // Guard forked/inherited summaries whose parent archive does not belong to this session.
    if (core.historicalNode(candidate)) {
      replacement = candidate;
    }
  } else if (!verified && isDshCompactionCheckpoint(message)) {
    const key = message.source?.compactionId !== undefined ? String(message.source.compactionId) : id;
    const candidate = core.replacementFor(key);
    if (candidate && core.historicalNode(candidate)) {
      replacement = candidate;
    }
  }

  // Only genuine human prompts (or unlabelled user messages) keep role='user' so host reminders
  // like repeat-tool-reminder can never steal latest-user protection from the actual human request.
  const sourceKind = message?.source?.kind;
  const isHostInjectedUserNotice =
    message.role === 'user' &&
    !replacement &&
    typeof sourceKind === 'string' &&
    sourceKind !== 'user';
  const role =
    message.role === 'tool'
      ? 'toolResult'
      : isHostInjectedUserNotice
        ? 'hostNotice'
        : String(message.role);

  const trustedReceipt = verified ? verified.receipt : (
    message.role === 'user' &&
    message?.source?.kind === PLUGIN_SOURCE_KIND &&
    message?.source?.form === 'notice' &&
    message?.source?.isReceipt === true &&
    Object.values(core.receipts).some((receipt) => textBlocks(content) === receiptMessage(receipt)));
  return {
    id,
    role,
    content,
    calls,
    bodyContent,
    callContents,
    replacement,
    ...(trustedReceipt ? { receipt: true } : {}),
    ...(message.role === 'tool' && message.isError === true ? { isError: true } : {}),
    resultFor: message.role === 'tool' ? String(message.toolCallId) : undefined,
  };
}

/**
 * Report DSH TokenUsage to PenroLoop.
 * In DSH v0.3, `inputTokens`, `cacheReadTokens`, and `cacheWriteTokens` are disjoint;
 * PenroLoop expects total `input` including cached tokens. Missing `cacheReadTokens`
 * normalizes to 0 to match DSH's own cumulative cache-hit denominator.
 */
export function observeUsage(core: PenroLoop, usage: Host | undefined): boolean {
  if (!usage || typeof usage !== 'object') return false;
  const uncached = usage.inputTokens;
  const output = usage.outputTokens;
  if (!Number.isSafeInteger(uncached) || uncached < 0 || !Number.isSafeInteger(output) || output < 0) return false;
  const cacheRead = Number.isSafeInteger(usage.cacheReadTokens) && usage.cacheReadTokens >= 0 ? usage.cacheReadTokens : 0;
  const cacheWrite = Number.isSafeInteger(usage.cacheWriteTokens) && usage.cacheWriteTokens >= 0 ? usage.cacheWriteTokens : 0;
  const input = uncached + cacheRead + cacheWrite;
  core.recordUsage({ input, output, cached: cacheRead });
  return true;
}

function safeRead<T>(fn: (() => T) | undefined): T | undefined {
  if (typeof fn !== 'function') return undefined;
  try {
    return fn();
  } catch {
    return undefined;
  }
}

function modelSettingsFor(session: Host, agent: Host | undefined, options: DshOptions, selectedModel?: string) {
  const reqCtx = safeRead(() => session?.requestContext?.());
  const header = safeRead(() => session?.requestHeader?.());
  const model = selectedModel ?? reqCtx?.model ?? header?.config?.model ?? agent?.options?.model ?? options.model;
  const rawWindow = Number.isSafeInteger(reqCtx?.contextWindow) && reqCtx.contextWindow > 0 ? (reqCtx.contextWindow as number) : undefined;
  const requestedReserve =
    Number.isSafeInteger(options.reserveTokens) && options.reserveTokens! >= 0
      ? options.reserveTokens!
      : rawWindow
        ? Math.min(16000, Math.floor(rawWindow / 2))
        : 16000;
  const reserve = rawWindow ? Math.min(requestedReserve, Math.max(0, rawWindow - 1)) : requestedReserve;
  let usableWindow: number | undefined;
  if (Number.isSafeInteger(options.usableWindow) && options.usableWindow! > 0) {
    usableWindow = rawWindow ? Math.min(options.usableWindow!, rawWindow) : options.usableWindow!;
  } else if (rawWindow) {
    usableWindow = Math.max(1, rawWindow - reserve);
  }
  const window = rawWindow ?? (usableWindow ? usableWindow + reserve : 128000);
  return { model, cost: options.cost, usableWindow, window };
}

function updateNodeCounts(state: SessionState, nodes: readonly Node[]): void {
  state.nodeCount = nodes.length;
  let summaries = 0;
  for (const n of nodes) {
    if (n.text !== undefined) summaries += 1;
  }
  state.summaryCount = summaries;
}

interface SurfaceIndex {
  order: number[];
  posBySeq: Map<number, number>;
  msgBySeq: Map<number, Host>;
  seqById: Map<string, number>;
  summarySeq: Map<string, number>;
}

function buildSurfaceIndex(session: Host, state: SessionState): SurfaceIndex {
  const order: number[] = Array.isArray(session.surface?.nodes) ? [...session.surface.nodes] : [];
  const posBySeq = new Map(order.map((seq, i) => [seq, i]));
  const seqById = new Map<string, number>();
  const msgBySeq = new Map<number, Host>();
  const summarySeq = new Map<string, number>();
  const derived: Host[] = typeof session.deriveMessages === 'function' ? session.deriveMessages() : [];
  for (const msg of derived) {
    const id = String(msg.id);
    const seq = state.seqByMessageId.get(id);
    if (seq === undefined || !posBySeq.has(seq) || seqById.has(id)) continue;
    seqById.set(id, seq);
    msgBySeq.set(seq, msg);
    const replacement = trustedReplacement(state, seq, msg);
    if (replacement) summarySeq.set(replacement, summarySeq.has(replacement) ? -1 : seq);
  }
  return { order, posBySeq, seqById, msgBySeq, summarySeq };
}

function trustedReplacement(state: SessionState, seq: number, msg: Host): string | undefined {
  const native = state.nativeTrusted.get(seq);
  const id = isPenroSummary(msg) && same(state.trusted.get(seq), msg) ? String(msg.source.replacementId)
    : native && same(native.message, msg) ? state.core.replacementFor(native.key)
    : undefined;
  return id && state.core.historicalNode(id) ? id : undefined;
}

function syncSessionMessages(state: SessionState, boundary?: string, index?: SurfaceIndex): Node[] {
  const records: Message[] = [];
  const derived: Host[] = index ? [...index.msgBySeq.values()] : state.session.deriveMessages?.() ?? [];
  const seen = new Set<string>();
  for (const msg of derived) {
    if (isPenroNotice(msg) || isPenroDeleted(msg) || isProtectedHostContext(msg)) continue;
    const id = String(msg.id);
    if (seen.has(id)) throw Error('Ambiguous DSH message identity on the live surface');
    seen.add(id);
    const seq = state.seqByMessageId.get(id);
    const replacement = seq === undefined ? undefined : trustedReplacement(state, seq, msg);
    const receipt = seq !== undefined && msg.source?.isReceipt === true && same(state.trusted.get(seq), msg);
    records.push(publicMessage(msg, state.core, { replacement, receipt }));
  }
  const nodes = state.core.syncFromHost(records, { strict: true, scope: { branch: boundary ? [boundary] : [], boundary } });
  updateNodeCounts(state, nodes);
  return nodes;
}

function legacyPublication(event: Host): boolean {
  const source = event.data?.source;
  return event.type === 'user/message' && event.data?.role === 'user' && source?.kind === PLUGIN_SOURCE_KIND &&
    source.settlementId === undefined && (isPenroSummary(event.data) || isPenroDeleted(event.data) || source.isReceipt === true);
}

function verifyLegacyPublications(
  state: SessionState, archive: LegacyReceiptBatch, events: readonly Host[], before: readonly number[],
  published: readonly Host[], result: Host,
): boolean {
  const order = [...before];
  const ids = new Map<string, number>(), summaries = new Map<string, number>(), native = new Map<string, number>();
  const at = (seq: number) => extractMessageFromEvent(events[seq]);
  const index = (map: Map<string, number>, id: string, seq: number) => map.set(id, map.has(id) ? -1 : seq);
  for (const seq of order) {
    const m = at(seq);
    if (!m) continue;
    index(ids, String(m.id), seq);
    if (isPenroSummary(m) && same(state.trusted.get(seq), m)) index(summaries, m.source.replacementId, seq);
    if (isDshCompactionCheckpoint(m)) index(native, String(m.source.compactionId ?? m.id), seq);
  }
  function sources(id: string): (number | undefined)[] | undefined {
    const node = state.core.historicalNode(id);
    if (!node || (!node.complete && id !== archive.self)) return;
    if (node.text === undefined) return node.messages?.map((m) => {
      const seq = ids.get(m.id);
      return m.receipt && (!offset(seq) || !same(state.trusted.get(seq), at(seq))) ? undefined : seq;
    });
    if (!node.hostKey) return [summaries.get(id)];
    const seq = native.get(node.hostKey);
    if (offset(seq) && textBlocks(at(seq)?.content) === node.text) return [seq];
  }
  const receiptSource = { kind: PLUGIN_SOURCE_KIND, form: 'notice', summary: archive.receipt.slice(0, 120), isReceipt: true };
  const receipt = receiptMessage(archive.receipt);
  let cursor = 0;
  function take(source: Host, text: string, segment?: number[]): boolean {
    const event = published[cursor++];
    return !!event && own(state.session, event.seq) && state.seqByMessageId.get(event.data.id) === event.seq &&
      same(event.data.source, source) && same(event.data.content, [{ type: 'text', text }]) &&
      same(event.surfaceOp, segment ? { op: 'replace', startSeq: segment[0], endSeq: segment.at(-1) } : 'append') &&
      same(event.sourceEventSeqs, segment) && foldSurface(order, event);
  }
  let receiptEmitted = false;
  for (const edit of archive.edits) {
    if (edit.insertAfter || (edit.target && !sources(edit.target)?.every((seq) => offset(seq) && order.includes(seq)))) return false;
    const self = edit.sources.includes(archive.self);
    const claimed = new Set<number>();
    for (const id of edit.sources) {
      const seqs = sources(id);
      if (!seqs?.length || !seqs.every(offset)) return false;
      for (const seq of seqs) claimed.add(seq);
    }
    if (self) claimed.add(result.seq);
    const positions = [...claimed].map((seq) => order.indexOf(seq)).sort((a, b) => a - b);
    if (!positions.length || positions[0] < 0) return false;
    let from = positions[0];
    while (self && from > 0) {
      const prev = at(order[from - 1]);
      if (!prev || (!isPenroNotice(prev) && !isPenroDeleted(prev))) break;
      from--;
    }
    const parts: number[][] = [];
    let segment: number[] = [];
    for (const seq of order.slice(from, positions.at(-1)! + 1)) {
      const m = at(seq);
      if (m && isProtectedHostContext(m)) {
        if (claimed.has(seq)) return false;
        if (segment.length) parts.push(segment);
        segment = [];
      } else {
        if (m && !claimed.has(seq) && !isPenroNotice(m) && !isPenroDeleted(m)) return false;
        segment.push(seq);
      }
    }
    if (segment.length) parts.push(segment);
    if (!parts.length || (self && !parts.at(-1)!.includes(result.seq))) return false;
    const summary = edit.replacement ? state.core.historicalNode(edit.replacement) : undefined;
    if (edit.replacement && (summary?.text === undefined || !same(summary.sources, edit.sources))) return false;
    for (const [i, part] of parts.entries()) {
      const last = i === parts.length - 1;
      if (!last && part.length === 1 && textBlocks(at(part[0])?.content).length <= 2000) continue;
      if (last && summary) {
        if (!take({ kind: PLUGIN_SOURCE_KIND, replacementId: summary.id }, summaryMessage(summary), part)) return false;
      } else if (last && self) {
        if (!take(receiptSource, receipt, part)) return false;
        receiptEmitted = true;
      } else if (!take(DELETED_SOURCE, '<penro_deleted/>', part)) return false;
    }
  }
  return (receiptEmitted || take(receiptSource, receipt)) && cursor === published.length;
}

function makeBatch(state: SessionState, p: PendingReplace, result: Host, stepStart: Host, preview: HostedPreview,
  beforeNodes: Node[], index: SurfaceIndex, persistence: Host): BatchEvidence {
  const { session } = state;
  const { position, assistant, call } = p.writer;
  const { order, seqById, msgBySeq, posBySeq, summarySeq } = index;
  const byId = new Map(beforeNodes.map((n) => [n.id, n]));
  const summaries = new Map(preview.messages.map((n) => [n.id, n]));
  const taken = new Set<number>();
  const batch: BatchInput[] = [];
  const start = session.seq as number;
  const source = { kind: PLUGIN_SOURCE_KIND, settlementId: p.intent.id };
  const receipt = makeUserMessage(receiptMessage(preview.receipt), {
    ...source, form: 'notice', isReceipt: true, summary: preview.receipt.slice(0, 120),
  });
  let receiptEmitted = false;
  for (const edit of preview.changes) {
    const self = edit.sources.includes(p.intent.self);
    const summary = edit.replacement ? summaries.get(edit.replacement) : undefined;
    if (edit.replacement && summary?.text === undefined) throw Error('Missing staged DSH replacement summary');
    const output = summary ? makeUserMessage(summaryMessage(summary), { ...source, replacementId: summary.id })
      : self ? receipt : undefined;
    if (edit.insertAfter) throw Error('An unbound append is not a complete DSH replacement span');
    const claimed = new Set<number>();
    for (const id of edit.sources) {
      const node = byId.get(id);
      const seqs = node?.text !== undefined ? [summarySeq.get(id)] : node?.messages?.map((m) => seqById.get(m.id));
      if (!node?.complete || !seqs?.length || seqs.some((seq) => seq === undefined || !posBySeq.has(seq) || claimed.has(seq)))
        throw Error('A complete replacement source cannot be mapped unambiguously to the DSH surface');
      for (const seq of seqs as number[]) claimed.add(seq);
    }
    if (self && (edit.sources.length !== 1 || claimed.size !== 2 || !claimed.has(position.assistantSeq) || !claimed.has(result.seq)))
      throw Error('The DSH replacement cannot prove the complete self call and result');
    const positions = [...claimed].map((seq) => posBySeq.get(seq)!).sort((a, b) => a - b);
    let from = positions[0];
    if (self) {
      while (from > 0) {
        const msg = msgBySeq.get(order[from - 1]);
        if (!msg || !(isPenroNotice(msg) || isPenroDeleted(msg)) || taken.has(order[from - 1])) break;
        from--;
      }
    }
    const segments: number[][] = [];
    let segment: number[] = [];
    for (const seq of order.slice(from, positions.at(-1)! + 1)) {
      const m = msgBySeq.get(seq);
      if (m && isProtectedHostContext(m)) {
        if (claimed.has(seq)) throw Error('A selected source overlaps a protected DSH host anchor');
        if (segment.length) segments.push(segment);
        segment = [];
        continue;
      }
      if (taken.has(seq) || (!claimed.has(seq) && !(m ? isPenroNotice(m) || isPenroDeleted(m) : state.emptySlots.has(seq))))
        throw Error('The selected DSH span includes an unclaimed or ambiguous message');
      taken.add(seq);
      segment.push(seq);
    }
    if (segment.length) segments.push(segment);
    if (!segments.length || (self && !segments.some((seg) => seg.includes(position.assistantSeq) && seg.includes(result.seq))))
      throw Error('Protected anchors prevent an intact DSH replacement');
    for (const [i, seg] of segments.entries()) {
      const message = i === segments.length - 1 && output ? output : makeDeletedTombstone();
      batch.push(['user/message', message, {
        surfaceOp: { op: 'replace', startSeq: seg[0], endSeq: seg.at(-1)! }, sourceEventSeqs: seg,
      }]);
      if (message === receipt) receiptEmitted = true;
    }
  }
  if (!batch.length) throw Error('The DSH replacement has no publishable spans');
  if (!receiptEmitted) batch.push(['user/message', receipt, { surfaceOp: 'append' }]);
  return {
    version: 1, id: p.intent.id, session: session.id, header: headerFact(session.header),
    ...(typeof persistence.persistenceId === 'string' ? { persistenceId: persistence.persistenceId } : {}),
    position, assistant: fact(assistant), call: fact(call), result: { seq: result.seq, id: result.data.message.id, fact: fact(result) },
    boundary: { seq: stepStart.seq, turn: stepStart.data.turn, step: stepStart.data.step },
    start, before: order, after: applyBatch(order, start, batch), batch,
  };
}

function readyEvidence(entry: HostedEntry, session: Host): BatchEvidence | undefined {
  const item = entry.ready?.evidence as BatchEvidence | undefined;
  if (!item || item.version !== 1 || item.id !== entry.intent.id || item.session !== session.id ||
    item.header !== headerFact(session.header) || !item.position || !same(item.position, entry.intent.position) ||
    item.position.assistantId !== entry.intent.assistant || item.position.callId !== entry.intent.callId ||
    !offset(item.position.assistantSeq) || !offset(item.position.callSeq) || !offset(item.result?.seq) ||
    !offset(item.boundary?.seq) || !offset(item.start) || !Array.isArray(item.batch) || !item.batch.length ||
    !Array.isArray(item.before) || !Array.isArray(item.after) || item.result.id !== entry.ready?.result ||
    entry.ready.boundary !== 'dsh:' + item.boundary.seq ||
    !(item.position.assistantSeq < item.position.callSeq && item.position.callSeq < item.result.seq &&
      item.result.seq < item.boundary.seq && item.boundary.seq < item.start) ||
    item.boundary.turn !== item.position.turn || item.boundary.step !== item.position.step + 1) return;
  try {
    const ids = new Set<string>();
    const receipts = item.batch.filter(([, data]) => data.source?.isReceipt === true);
    if (receipts.length !== 1 || textBlocks(receipts[0][1].content) !== receiptMessage(entry.intent.receipt) ||
      item.batch.some(([type, data]) => type !== 'user/message' || data.role !== 'user' ||
        data.source?.kind !== PLUGIN_SOURCE_KIND || typeof data.id !== 'string' || !data.id ||
        (ids.has(data.id) || !ids.add(data.id))) ||
      ![item.position.assistantSeq, item.result.seq].every((s) => item.before.includes(s) && !item.after.includes(s)) ||
      !same(applyBatch(item.before, item.start, item.batch), item.after)) return;
  } catch { return; }
  return item;
}

function alreadySpilledByHost(text: string): boolean {
  return (
    /Full formatted result stored at:/i.test(text) ||
    /\[(?:output truncated|some output was dropped from memory); full output:/i.test(text) ||
    /\[.*omitted.*spill|Full output saved to:|read this file directly for omitted lines\./i.test(text)
  );
}

/** Create a DeepSeek Harness (v0.3+) Cordis plugin for Penro Loop. */
export function createDshPlugin(defaults: DshOptions = {}) {
  const apply = (ctx: Host, runtimeConfig: DshOptions = {}) => {
    const baseOptions: DshOptions = Object.freeze({ ...defaults, ...runtimeConfig });
    const sessions = new Map<string, SessionState>();
    const retiredSessions = new WeakSet<Host>();
    const retiredAgents = new WeakSet<Host>();

    function resolveDirForSession(sessionId: string): string {
      if (!isSafeSessionId(sessionId)) {
        throw Error('Invalid sessionId');
      }
      return sessionDirectory(resolveDshHome(baseOptions.dshHome), sessionId, baseOptions.storageRoot);
    }

    function stateFor(session: Host, agent?: Host, selectedModel?: string): SessionState {
      const sessionId = String(session.id);
      const previous = sessions.get(sessionId);
      if (retiredSessions.has(session) || (agent && retiredAgents.has(agent)) ||
        (typeof ctx.sessions?.get === 'function' && ctx.sessions.get(session.id) !== session))
        throw Error('DSH session or agent has been released');
      const existing = previous?.session === session ? previous : undefined;
      if (previous && !existing) retire(previous);
      if (existing && agent && existing.agent && existing.agent !== agent)
        throw Error('DSH session is owned by a different agent generation');
      if (existing && agent) existing.agent = agent;
      const settings = modelSettingsFor(session, agent ?? existing?.agent, baseOptions, selectedModel);
      if (existing) {
        if (
          existing.model !== settings.model ||
          existing.window !== settings.window ||
          existing.usableWindow !== settings.usableWindow
        ) {
          existing.model = settings.model;
          existing.window = settings.window;
          existing.usableWindow = settings.usableWindow;
          existing.core.updateModel(settings);
        }
        return existing;
      }
      const workspace = session?.header?.cwd ?? process.cwd();
      const directory = resolveDirForSession(sessionId);
      const persisted = readPersistedState(directory);
      const effectivePreset = persisted.preset ?? baseOptions.preset;
      const core = new DshPenroLoop({
        ...baseOptions,
        ...(effectivePreset ? { preset: effectivePreset } : {}),
        ...settings,
        session: sessionId,
        directory,
        workspace,
      });
      const state: SessionState = {
        core,
        session,
        agent,
        directory,
        frozen: persisted.frozen,
        preset: persisted.preset,
        window: settings.window,
        usableWindow: settings.usableWindow,
        model: settings.model,
        noticeKind: '',
        lastAction: '',
        nodeCount: 0,
        summaryCount: 0,
        persistedTelemetry: persisted.telemetry ?? emptyTelemetry(),
        seqByMessageId: new Map(),
        messageIdBySeq: new Map(),
        emptySlots: new Set(),
        trusted: new Map(),
        nativeEvents: new Map(),
        nativePending: new Map(),
        nativeTrusted: new Map(),
        legacyNativeKeys: new Set(),
        previews: new Map(),
        feed: new Map(),
        cursor: 0,
        usageSeqs: new Set(),
        calls: new Map(),
        blocked: new Set(),
        legacyPending: persisted.pendingCommit,
        persistedIssue: persisted.issue,
        hydrated: false,
      };
      // Initialize cached node/summary counts once on attach without calling view() on every poll.
      updateNodeCounts(state, core.view());
      sessions.set(sessionId, state);
      baseOptions.onCore?.(core, sessionId);
      return state;
    }

    function mergedStatusFor(state: SessionState): Host {
      const live = state.core.status();
      const base = state.persistedTelemetry;
      const localCompactions = base.localCompactions + live.local_compaction_count;
      const nativeCompactions = base.nativeCompactions + live.native_compaction_count;
      const savedTokens = base.savedTokens + live.savedTokens;
      const offloadCount = base.offloadCount + live.bash_ingress_offload_count;
      const offloadSavedTokens = base.offloadSavedTokens + live.bash_ingress_saved_tokens;
      return {
        ...live,
        local_compaction_count: localCompactions,
        native_compaction_count: nativeCompactions,
        compaction_count: localCompactions + nativeCompactions,
        append_count: base.appendCount + live.append_count,
        fold_count: base.foldCount + live.fold_count,
        delete_count: base.deleteCount + live.delete_count,
        savedTokens,
        logicalInput: live.input !== undefined ? live.input + savedTokens : live.logicalInput,
        bash_ingress_offload_count: offloadCount,
        bash_ingress_saved_tokens: offloadSavedTokens,
      };
    }

    async function snapshotFor(sessionId: string): Promise<Host> {
      let state = sessions.get(sessionId);
      const liveSession = ctx.sessions?.get?.(sessionId);
      if (liveSession && state?.session !== liveSession) state = stateFor(liveSession);
      if (state && liveSession) await ensureHydrated(state, liveSession);
      if (state && !current(state)) state = undefined;
      if (!state) {
        const dir = resolveDirForSession(sessionId);
        const persisted = readPersistedState(dir);
        return {
          sessionId,
          ready: true,
          preset: persisted.preset ?? baseOptions.preset ?? 'latest',
          frozen: persisted.frozen,
          window: baseOptions.usableWindow ? baseOptions.usableWindow + (baseOptions.reserveTokens ?? 16000) : 128000,
          noticeKind: '',
          lastAction: persisted.issue ?? (persisted.pendingCommit ? 'Legacy DSH evidence has not been checked.' : ''),
          summaries: 0,
          nodes: 0,
          status: null,
        };
      }
      return {
        sessionId,
        ready: false,
        preset: state.core.preset,
        frozen: state.frozen,
        window: state.window,
        noticeKind: state.noticeKind,
        lastAction: state.diagnostic ?? state.lastAction,
        summaries: state.summaryCount,
        nodes: state.nodeCount,
        status: mergedStatusFor(state),
      };
    }

    ctx.systemPrompt.section({
      name: 'penro-loop',
      order: baseOptions.promptOrder ?? 200,
      text: (assembleCtx?: Host) => {
        const session = assembleCtx?.session;
        if (!session) return contextInstructions();
        const state = safeRead(() => stateFor(session));
        if (!state || state.frozen) return '';
        return (
          contextInstructions(state.core.archive) +
          (state.core.fidelityContract ? '\n' + state.core.fidelityContract : '')
        );
      },
    });

    function current(state: SessionState, agent?: Host, signal?: AbortSignal): boolean {
      return !signal?.aborted && !retiredSessions.has(state.session) &&
        sessions.get(String(state.session.id)) === state &&
        (!agent || (!retiredAgents.has(agent) && state.agent === agent && agent.session === state.session)) &&
        (typeof ctx.sessions?.get !== 'function' || ctx.sessions.get(state.session.id) === state.session);
    }

    function diagnostic(state: SessionState, key: string, text: string, block = false): void {
      state.diagnostic = text;
      state.newDiagnostic = text;
      if (block) state.blocked.add(key);
      state.core.noteDshIssue(key, text);
    }

    function stop(state: SessionState, p: PendingReplace, reason: string): void {
      if (state.pending === p) state.pending = undefined;
      try { state.core.stopHosted(p.intent.id, reason); }
      catch { state.blocked.add(p.intent.id); }
      diagnostic(state, p.intent.id, reason);
    }

    function retire(state: SessionState): void {
      if (state.pending) stop(state, state.pending, 'Penro replacement not applied: DSH agent or session was released.');
      retiredSessions.add(state.session);
      if (state.agent) retiredAgents.add(state.agent);
      if (sessions.get(String(state.session.id)) === state) sessions.delete(String(state.session.id));
    }

    function collectCheckpoint(state: SessionState, event: Host): void {
      if (event.type === 'compaction/start' || event.type === 'compaction/summary') state.nativeEvents.set(event.seq, event);
      if (event.type === 'user/message' && isDshCompactionCheckpoint(event.data)) state.nativePending.set(event.seq, event);
    }

    function adoptCheckpoints(state: SessionState): void {
      for (const [seq, event] of state.nativePending) {
        const { data, surfaceOp: op, sourceEventSeqs: refs } = event;
        const id = data.source?.compactionId;
        const [startSeq, summarySeq] = Array.isArray(refs) ? refs : [];
        const start = state.nativeEvents.get(startSeq), summary = state.nativeEvents.get(summarySeq);
        const shadowed = summary?.data?.shadowedSeqs;
        if (!own(state.session, seq) || data.source?.kind !== 'compact-checkpoint' || typeof id !== 'string' ||
          typeof data.id !== 'string' || start?.type !== 'compaction/start' || summary?.type !== 'compaction/summary' ||
          !own(state.session, startSeq) || !own(state.session, summarySeq) || !(startSeq < summarySeq && summarySeq < seq) ||
          start.data?.compactionId !== id || summary.data?.compactionId !== id || !Array.isArray(shadowed) ||
          !same(refs.slice(2), shadowed) || !shadowed.length || op?.op !== 'replace' ||
          op.startSeq !== shadowed[0] || op.endSeq !== shadowed.at(-1)) {
          state.nativePending.delete(seq);
          continue;
        }
        const ids = shadowed.filter((s) => !state.emptySlots.has(s)).map((s) => state.messageIdBySeq.get(s));
        const complete = ids.length === new Set(ids).size && ids.every((key): key is string => !!key);
        try {
          const legacy = !state.legacyNativeKeys.has(id) && state.core.hasLegacyNativeKey(id);
          const key = legacy ? id : data.id;
          if (legacy) state.legacyNativeKeys.add(id);
          else state.core.nativeCompacted({ key, checkpointId: 'dsh:' + seq + ':' + data.id,
            summary: textBlocks(data.content), prefixIds: complete ? ids : [] });
          state.nativeTrusted.set(seq, { message: data, key });
          state.nativePending.delete(seq);
          state.noticeKind = '';
          state.lastAction = 'Native compaction';
        } catch {
          diagnostic(state, 'native:' + seq, 'DSH native checkpoint verified; Penro accounting failed and will be retried.');
        }
      }
    }

    function usage(state: SessionState, event: Host): void {
      if (event.type === 'assistant/message' && own(state.session, event.seq) && !state.usageSeqs.has(event.seq) &&
        observeUsage(state.core, event.data?.usage)) state.usageSeqs.add(event.seq);
    }

    function consume(state: SessionState, event: Host, historical: boolean): void {
      recordEventIndex(state, event);
      if (!own(state.session, event.seq)) return;
      collectCheckpoint(state, event);
      usage(state, event);
      if (event.type === 'user/message' && isPenroNotice(event.data)) state.lastNoticeSeq = event.seq;
      if (historical) return;
      switch (event.type) {
        case 'step/start':
          state.step = event;
          state.assistant = undefined;
          state.calls.clear();
          state.previews.clear();
          break;
        case 'assistant/message':
          if (state.step?.data.turn === event.data.turn && state.step?.data.step === event.data.step) state.assistant = event;
          break;
        case 'tool/call': {
          const id = event.data?.callId;
          if (typeof id === 'string') state.calls.set(id, state.calls.has(id) ? null : event);
          break;
        }
        case 'tool/result': {
          const p = state.pending;
          if (p && event.sourceEventSeqs?.includes(p.writer.position.callSeq)) {
            if (p.result || !writerResult(state.session, p.writer, event)) p.ambiguous = true;
            else p.result = event;
          }
          const callSeq = event.sourceEventSeqs?.[0];
          const preview = state.previews.get(callSeq);
          if (!preview) break;
          state.previews.delete(callSeq);
          if (current(state, preview.agent, preview.signal) && !state.frozen && writerResult(state.session, preview.writer, event) &&
            event.data.message.isError === false && event.data.error === undefined && same(event.data.message.content, preview.content)) {
            try {
              if (state.core.acceptToolPreview('dsh:' + event.seq + ':' + event.data.message.id, preview.saved))
                state.lastAction = 'Offloaded ' + preview.saved.savedTokens + ' tokens';
            } catch { diagnostic(state, 'preview:' + event.seq, 'DSH tool preview was delivered, but Penro could not record its savings.'); }
          }
          break;
        }
        case 'user/message':
          if (event.data?.source?.kind === PLUGIN_SOURCE_KIND && event.data?.source?.diagnostic === state.newDiagnostic)
            state.newDiagnostic = undefined;
          if (event.surfaceOp === 'append' && event.data?.role === 'user' && event.data?.source?.kind === 'user')
            state.core.deliveredUserInput();
          break;
        case 'turn/end': {
          const pending = state.pending;
          if (pending && pending.writer.position.turn === event.data?.turn)
            stop(state, pending, 'Penro replacement not applied: DSH turn ended without an eligible next step.');
          state.previews.clear();
          break;
        }
      }
    }

    function drain(state: SessionState): void {
      while (state.feed.has(state.cursor)) {
        const event = state.feed.get(state.cursor)!;
        state.feed.delete(state.cursor++);
        consume(state, event, false);
      }
    }

    function legacy(state: SessionState, events: readonly Host[]): void {
      const archived = state.core.legacyReceiptBatches();
      const pending = state.legacyPending;
      if (!archived.size && !pending) return;
      type Candidate = { archive: LegacyReceiptBatch; writer: Writer; result?: Host; ambiguous?: boolean };
      const candidates = new Map<string, Candidate>();
      const calls = new Map<number, Candidate>();
      for (const event of events) {
        if (event.type === 'tool/call' && event.data?.name === 'penro_context') {
          const id = event.data.callId;
          const archive = archived.get(id);
          const assistantSeq = archive && state.seqByMessageId.get(archive.assistant);
          if (!archive || !offset(assistantSeq) || !own(state.session, event.seq)) continue;
          const writer = writerAt(state.session, events[assistantSeq], event, 'penro_context', true);
          if (!writer || (safeParseJson(event.data.arguments) as Host | null)?.action !== 'replace') continue;
          const previous = candidates.get(id);
          if (previous) { previous.ambiguous = true; continue; }
          const candidate = { archive, writer };
          candidates.set(id, candidate);
          calls.set(event.seq, candidate);
        } else if (event.type === 'tool/result') {
          for (const seq of Array.isArray(event.sourceEventSeqs) ? event.sourceEventSeqs : []) {
            const candidate = calls.get(seq);
            if (!candidate || !own(state.session, event.seq)) continue;
            if (candidate.result || !writerResult(state.session, candidate.writer, event)) candidate.ambiguous = true;
            else candidate.result = event;
          }
        }
      }
      const successful = new Map<number, { id: string; archive: LegacyReceiptBatch; result: Host }>();
      const resolved = new Set<string>();
      const clearPending = (id: string, archive: LegacyReceiptBatch) => {
        if (pending?.callId !== id || pending.receipt !== archive.receipt) return;
        state.legacyPending = undefined;
        persistStateBestEffort(state);
      };
      for (const [id, { archive, writer, result, ambiguous }] of candidates) {
        if (ambiguous || !result) continue;
        if (preparedResult(result, archive.receipt)) {
          successful.set(result.seq, { id, archive, result });
        } else if (result.data?.message?.isError === true) {
          try {
            if (state.core.quarantineLegacy(id, writer.position.assistantId)) {
              resolved.add(id);
              diagnostic(state, 'legacy:' + id, 'Legacy DSH replacement disabled: the original writer recorded an error.');
              clearPending(id, archive);
            }
          } catch { /* Keep the legacy evidence if local quarantine fails. */ }
        }
      }
      if (successful.size) {
        const order: number[] = [];
        let start: number | undefined;
        let before: number[] = [];
        for (const event of events) {
          if (!legacyPublication(event) || !own(state.session, event.seq)) start = undefined;
          else {
            if (start === undefined) { start = event.seq; before = [...order]; }
            if (event.data.source.isReceipt === true) {
              const self = event.surfaceOp === 'append' ? events[event.seq - 1] : event;
              const links = self?.sourceEventSeqs;
              const candidate = Array.isArray(links) ? successful.get(links.at(-1)) : undefined;
              if (candidate && start > candidate.result.seq && !resolved.has(candidate.id)) {
                const published = events.slice(start, event.seq + 1);
                if (verifyLegacyPublications(state, candidate.archive, events, before, published, candidate.result)) {
                  for (const item of published) state.trusted.set(item.seq, item.data);
                  resolved.add(candidate.id);
                  clearPending(candidate.id, candidate.archive);
                }
              }
              start = undefined;
            }
          }
          if (!foldSurface(order, event)) break;
        }
      }
      const unresolved = new Set(candidates.keys());
      if (pending && state.legacyPending) unresolved.add(pending.callId);
      for (const id of unresolved) {
        if (!resolved.has(id)) diagnostic(state, 'legacy:' + id,
          'Legacy DSH replacement evidence is incomplete; no old surface edits were replayed.');
      }
    }

    function trust(state: SessionState, evidence: BatchEvidence): void {
      for (const [i, [, data]] of evidence.batch.entries()) state.trusted.set(evidence.start + i, data);
    }

    async function recover(state: SessionState, events: readonly Host[]): Promise<void> {
      const session = state.session;
      const entries = state.core.hostedEntries('dsh');
      const active = entries.filter((entry) => entry.status === 'ready' || entry.status === 'adopted');
      const evidence = active.map((entry) => readyEvidence(entry, session));
      const restored = new Map<number, number[]>();
      const checkpoints = new Set(evidence.filter((item) => !!item).flatMap((item) => [item.start, item.start + item.batch.length]));
      if (checkpoints.size) {
        const order: number[] = [];
        let valid = true;
        for (const event of events) {
          if (valid && checkpoints.has(event.seq)) restored.set(event.seq, [...order]);
          valid = valid && foldSurface(order, event);
        }
        if (valid && checkpoints.has(events.length)) restored.set(events.length, [...order]);
      }
      for (const entry of entries) {
        if (!current(state)) return;
        if (entry.status === 'prepared') {
          if (state.pending?.intent.id !== entry.intent.id) {
            const reason = 'Penro replacement not applied: no verified DSH batch was staged in its original lifecycle.';
            try { state.core.stopHosted(entry.intent.id, reason); }
            catch { diagnostic(state, entry.intent.id, reason, true); }
          }
        } else if (entry.status === 'stopped' && entry.reason) {
          diagnostic(state, entry.intent.id, entry.reason);
        }
      }
      for (const [i, entry] of active.entries()) {
        if (!current(state)) return;
        const e = evidence[i];
        const key = entry.intent.id;
        const end = e ? e.start + e.batch.length : -1;
        const seedEnd = offset(session.firstLiveSeq) && session.firstLiveSeq === session.firstLifecycleSeq
          ? session.firstLiveSeq : 0;
        const cold = state.resumed === true || !!(e && seedEnd > e.position.callSeq);
        const persistence = backend(ctx);
        if (!persistence || !e || (e.persistenceId && persistence.persistenceId !== e.persistenceId) ||
          (entry.status === 'ready' && !cold)) {
          diagnostic(state, key, 'DSH persisted replacement evidence is unavailable or inconsistent; no replacement was replayed.', true);
          continue;
        }
        if ((cold && end > seedEnd) || !same(restored.get(e.start), e.before) || !same(restored.get(end), e.after)) {
          const reason = 'DSH persisted log does not contain the complete replacement batch at its original surface boundary.';
          if (!cold) { diagnostic(state, key, reason, true); continue; }
          try {
            if (entry.status === 'ready') state.core.stopHosted(key, reason);
            else state.core.quarantineHosted(key, reason);
            diagnostic(state, key, reason);
          } catch { diagnostic(state, key, reason, true); }
          continue;
        }
        try {
          const inSession = await verifyLog(session, e, entry.intent.text, (from, to) => readSpan(session, from, to));
          if (!current(state)) return;
          const onDisk = await readDisk(ctx, session, end, (read) => verifyLog(session, e, entry.intent.text, read));
          if (!current(state)) return;
          if (!inSession || !onDisk) {
            const reason = 'DSH cold readback conflicts with the original replacement evidence.';
            if (!cold) { diagnostic(state, key, reason, true); continue; }
            if (entry.status === 'adopted') state.core.quarantineHosted(key, reason);
            else state.core.stopHosted(key, reason);
            diagnostic(state, key, reason);
            continue;
          }
          if (entry.status === 'ready') state.core.commitHosted(key);
          trust(state, e);
          state.lastAction = entry.intent.receipt.replace(/\s+/g, ' ').slice(0, 48);
        } catch {
          if (current(state)) diagnostic(state, key, 'DSH replacement recovery could not be verified; no batch was republished.', true);
        }
      }
    }

    async function ensureHydrated(state: SessionState, session: Host): Promise<void> {
      if (!state.hydrated && !state.hydrating) {
        state.hydrating = (async () => {
          const end = offset(session.seq) ? session.seq : undefined;
          const events: readonly Host[] = typeof session.readEvents === 'function'
            ? end === undefined ? await session.readEvents() : await readSpan(session, 0, end) : [];
          if (!current(state)) return;
          for (const event of events) {
            const live = state.feed.get(event.seq);
            state.feed.delete(event.seq);
            consume(state, live ?? event, !live);
            state.cursor = event.seq + 1;
          }
          if (state.persistedIssue) diagnostic(state, 'dsh-state.json', state.persistedIssue);
          legacy(state, events);
          await recover(state, events);
          if (!current(state)) return;
          state.hydrated = true;
          drain(state);
          adoptCheckpoints(state);
          if (!state.frozen) safeRead(() => syncSessionMessages(state));
        })().catch((error) => {
          state.hydrating = undefined;
          if (current(state)) diagnostic(state, 'hydration', 'Could not verify DSH session history: ' + String(error), true);
        });
      }
      if (state.hydrating) await state.hydrating;
      if (!current(state) || !state.hydrated || !offset(session.seq) || session.seq <= state.cursor) return;
      const from = state.cursor;
      const missing = await readSpan(session, from, session.seq);
      if (!current(state)) return;
      for (const event of missing) if (event.seq >= state.cursor && !state.feed.has(event.seq)) state.feed.set(event.seq, event);
      drain(state);
    }

    function execution(state: SessionState, exec: Host, name: string, single: boolean): Writer | undefined {
      if (!current(state, exec.agent, exec.signal) || exec.name !== name || exec.parent !== undefined ||
        !exec.toolStep || typeof exec.callId !== 'string' || exec.rootCallId !== exec.callId || !exec.signal || !state.step) return;
      const writer = writerAt(state.session, state.assistant, state.calls.get(exec.callId) ?? undefined, name, single);
      if (writer && writer.position.turn === state.step.data.turn && writer.position.step === state.step.data.step &&
        same(safeParseJson(writer.call.data.arguments), exec.arguments)) return writer;
      return undefined;
    }

    function capabilities(state: SessionState): Host | undefined {
      const { session } = state;
      if (typeof ctx.sessions?.get !== 'function' || typeof ctx.sessions?.flush !== 'function' ||
        typeof session.append !== 'function' || typeof session.readEvents !== 'function' ||
        typeof session.isOwnSeq !== 'function' || !offset(session.seq)) return;
      return backend(ctx);
    }

    async function publish(state: SessionState, p: PendingReplace, signal: AbortSignal, step: Host): Promise<void> {
      const { session } = state;
      const active = () => current(state, p.agent, signal) && !p.signal.aborted && !state.frozen;
      let e: BatchEvidence;
      const key = p.intent.id;
      let attempted = false;
      try {
        const persistence = capabilities(state);
        const result = p.result;
        if (!persistence || !active() || p.ambiguous || !result || !preparedResult(result, p.intent.text) ||
          !writerResult(session, p.writer, result) || result.seq >= step.seq || !own(session, step.seq)) {
          stop(state, p, 'Penro replacement not applied: DSH final writer result was missing, failed, changed, or ambiguous.');
          return;
        }
        const start = session.seq as number;
        await readDisk(ctx, session, 0, async () => undefined);
        if (!active() || session.seq !== start) {
          stop(state, p, 'Penro replacement not applied: DSH session changed or was cancelled before publication.');
          return;
        }
        const index = buildSurfaceIndex(session, state);
        if (session.surface.nodes.length !== index.msgBySeq.size + index.order.filter((s) => state.emptySlots.has(s)).length ||
          !same(index.msgBySeq.get(p.writer.position.assistantSeq), p.writer.assistant.data.message) ||
          !same(index.msgBySeq.get(result.seq), result.data.message)) {
          stop(state, p, 'Penro replacement not applied: DSH live call/result or surface slots no longer agree with the writer.');
          return;
        }
        const boundary = 'dsh:' + step.seq;
        const before = syncSessionMessages(state, boundary, index);
        const preview = state.core.previewHosted(key, result.data.message.id, boundary);
        e = makeBatch(state, p, result, step, preview, before, index, persistence);
        state.core.stageHosted(preview, e);
        if (!active() || session.seq !== start || !same(session.surface.nodes, e.before) ||
          ![e.position.assistantSeq, e.position.callSeq, e.result.seq, e.boundary.seq].every((seq) => own(session, seq))) {
          stop(state, p, 'Penro replacement not applied: DSH session changed before batch publication.');
          return;
        }
        let returned: readonly Host[] | undefined;
        let threw = false;
        attempted = true;
        try { returned = session.append(structuredClone(e.batch)); }
        catch { threw = true; }
        const end = e.start + e.batch.length;
        const liveEnd = session.seq;
        if (threw && liveEnd === e.start && same(session.surface.nodes, e.before)) {
          stop(state, p, 'Penro replacement not applied: DSH rejected the complete batch without publishing changes.');
          return;
        }
        if (!active()) {
          if (current(state)) diagnostic(state, key, 'DSH batch attempted; live durability is unconfirmed after cancellation.', true);
          return;
        }
        const logged = await readSpan(session, e.start, end);
        if (!active()) {
          if (current(state)) diagnostic(state, key, 'DSH batch attempted; live durability is unconfirmed after cancellation.', true);
          return;
        }
        if ((!threw && (!Array.isArray(returned) || !batchMatches(session, e, returned))) || liveEnd !== end || session.seq !== end ||
          !batchMatches(session, e, logged) || !same(session.surface.nodes, e.after)) {
          diagnostic(state, key, 'DSH batch publication is uncertain or conflicts with the live surface; persistence is unconfirmed.', true);
          return;
        }
        if (await ctx.sessions.flush(session) !== true) {
          if (current(state)) diagnostic(state, key, 'DSH batch is live, but persistence was not confirmed by flush.', true);
          return;
        }
        if (!active()) {
          if (current(state)) diagnostic(state, key, 'DSH batch is live; archive settlement was deferred after cancellation.', true);
          return;
        }
        const persisted = await readDisk(ctx, session, end, (read) => verifyLog(session, e, p.intent.text, read));
        if (!active()) {
          if (current(state)) diagnostic(state, key, 'DSH batch is live; archive settlement was deferred after cancellation.', true);
          return;
        }
        if (!persisted || session.seq !== end || !same(session.surface.nodes, e.after)) {
          diagnostic(state, key, 'DSH batch is live; persistent readback or the current surface did not confirm settlement.', true);
          return;
        }
        state.core.commitHosted(key);
        trust(state, e);
        state.pending = undefined;
        state.noticeKind = '';
        state.lastNoticeSeq = undefined;
        state.lastAction = preview.receipt.replace(/\s+/g, ' ').slice(0, 48);
        syncSessionMessages(state);
        persistStateBestEffort(state);
      } catch (err) {
        if (!current(state)) return;
        if (attempted) diagnostic(state, key, 'DSH batch was attempted; live persistence or archive settlement was not confirmed: ' + (err as Error).message, true);
        else stop(state, p, 'Penro replacement not applied: ' + (err as Error).message);
      } finally {
        if (state.pending === p) state.pending = undefined;
      }
    }

    ctx.on?.('agent/created', async (payload: Host) => {
      const agent = payload?.agent;
      const session = agent?.session;
      if (!session) return;
      const state = safeRead(() => stateFor(session, agent));
      if (state) {
        state.resumed = payload.source === 'resume';
        await ensureHydrated(state, session);
      }
    });
    ctx.on?.('agent/disposed', (payload: Host) => {
      const agent = payload?.agent;
      if (!agent) return;
      retiredAgents.add(agent);
      const state = sessions.get(String(agent.session?.id));
      if (state && state.agent === agent) retire(state);
    });
    ctx.on?.('session/disposed', (session: Host) => {
      if (!session) return;
      retiredSessions.add(session);
      const state = sessions.get(String(session.id));
      if (state && state.session === session) retire(state);
    });
    ctx.on?.('session/event', (session: Host, event: Host) => {
      if (!session?.id || !event || !offset(event.seq)) return;
      const state = safeRead(() => stateFor(session));
      if (!state || event.seq < state.cursor) return;
      usage(state, event);
      state.feed.set(event.seq, event);
      if (state.hydrated) drain(state);
    });

    ctx.on?.('agent/pre-step', async (payload: Host, next: () => Promise<Host>) => {
      const { agent, turn, step, signal } = payload;
      const session = agent?.session;
      const state = session ? safeRead(() => stateFor(session, agent, payload.modelSelection?.model)) : undefined;
      if (!state || !session) return next();
      await ensureHydrated(state, session);
      const decision = await next();
      if (!current(state, agent)) return decision;
      const p = state.pending;
      if (p && turn === p.writer.position.turn && step === p.writer.position.step + 1) {
        if (p.agent !== agent || p.signal.aborted || signal?.aborted || decision?.kind !== 'enter' || state.frozen)
          stop(state, p, 'Penro replacement not applied: the next DSH step was rejected, cancelled, or frozen.');
        else p.next = { turn, step, signal };
      } else if (p && (turn !== p.writer.position.turn || step > p.writer.position.step + 1)) {
        stop(state, p, 'Penro replacement not applied: its next DSH step was missed.');
      }
      if (decision?.kind !== 'enter' || !current(state, agent, signal) || !state.hydrated) return decision;
      adoptCheckpoints(state);
      if (state.frozen || !safeRead(() => syncSessionMessages(state))) return decision;
      const incoming: Host[] = Array.isArray(decision.messages) ? decision.messages : [];
      const issue = state.newDiagnostic;
      const transient = issue ?? (state.pending?.next ? undefined : state.core.buildTransientNotice());
      if (!transient) { state.noticeKind = ''; return decision; }
      const kind = classifyNoticeKind(transient);
      const escalated = kind === 'urgent' && state.noticeKind !== 'urgent';
      state.noticeKind = kind;
      if (!issue && state.lastNoticeSeq !== undefined && session.surface?.nodes?.at(-1) === state.lastNoticeSeq && !escalated) return decision;
      return { ...decision, messages: [...incoming, makeUserMessage(transient, {
        kind: PLUGIN_SOURCE_KIND, form: 'notice', ...(issue ? { diagnostic: issue } : {}),
        summary: issue ? 'Penro Loop settlement diagnostic' : kind === 'urgent' ? 'Penro Loop urgent context notice' : 'Penro Loop compaction notice',
      })] };
    });

    // An outer pre-step middleware can still reject an inner enter. Both supported DSH versions publish
    // step/start only after the complete waterfall accepts, then await agent/request before model admission.
    ctx.on?.('agent/request', async (payload: Host, next: () => Promise<Host>) => {
      const decision = await next();
      const { agent, turn, step, signal } = payload;
      const session = agent?.session;
      const state = sessions.get(String(session?.id));
      if (!state || state.session !== session || !current(state, agent)) return decision;
      const p = state.pending;
      const boundary = state.step;
      if (p?.next && boundary && boundary.data.turn === turn && boundary.data.step === step &&
        p.next.turn === turn && p.next.step === step && p.next.signal === signal && p.agent === agent) {
        state.pending = undefined;
        await publish(state, p, signal, boundary);
      }
      return decision;
    });

    if (baseOptions.offload !== false) {
      ctx.on?.('tools/post-execute', async (exec: Host, result: Host, next: () => Promise<Host>) => {
        const decision = await next();
        if (decision?.kind !== 'accept' || Object.hasOwn(decision, 'value') || result?.isError !== false ||
          exec?.name === 'penro_context') return decision;
        const session = exec?.agent?.session;
        const state = sessions.get(String(session?.id));
        if (!state || state.session !== session || !state.hydrated || state.frozen || !current(state, exec.agent, exec.signal)) return decision;
        const writer = execution(state, exec, exec.name, false);
        if (!writer) return decision;
        const content: Host[] = decision.content ?? result.content ?? [];
        if (!Array.isArray(content)) return decision;
        const text = content.filter((block) => block?.type === 'text').map((block) => String(block.text ?? '')).join('\n');
        if (!text || alreadySpilledByHost(text)) return decision;
        const args = exec.arguments && typeof exec.arguments === 'object' ? exec.arguments : {};
        try {
          const saved = state.core.prepareToolPreview({
            toolName: exec.name,
            path: typeof args.file_path === 'string' ? args.file_path : typeof args.path === 'string' ? args.path : undefined,
            command: typeof args.command === 'string' ? args.command : undefined,
            text,
            isError: false,
          });
          if (!saved) return decision;
          const replaced = [{ type: 'text', text: saved.preview }, ...content.filter((b) => b?.type !== 'text')];
          state.previews.set(writer.position.callSeq, { writer, content: structuredClone(replaced), saved, agent: exec.agent, signal: exec.signal });
          return { ...decision, content: replaced };
        } catch { return decision; }
      });
    }

    ctx.tools.register({
      name: 'penro_context',
      description: tool.description,
      parameters: tool.schema,
      host: 'independent',
      isConcurrencySafe: () => false,
      output: {
        schema: {
          type: 'object',
          properties: {
            status: { type: 'string' },
            text: { type: 'string' },
            prepared_id: { type: 'string' },
            self_id: { type: 'string' },
          },
          required: ['status', 'text'],
        },
        render(_args: unknown, value: unknown) {
          const text = String((value as { text?: string })?.text ?? '');
          return [{ type: 'text', text }];
        },
      },
      async execute(args: unknown, exec: Host) {
        const parsed = parsePenroContextArgs(args);
        const actionName = parsed.action;
        const session = exec?.agent?.session;
        if (!session) throw Error('penro_context requires an active DSH session');
        const state = stateFor(session, exec.agent);
        await ensureHydrated(state, session);
        if (!current(state, exec.agent, exec.signal)) throw Error('DSH tool execution was cancelled or released');

        const before = syncSessionMessages(state);
        const writer = execution(state, exec, 'penro_context', actionName !== 'find');
        if (actionName === 'find') {
          const self = writer && before.find((n) => n.messages?.some((m) => m.id === writer.position.assistantId));
          const hits = formatHits(state.core.find(parsed.queries as string[])) || 'No matching current groups. Try a shorter case-sensitive literal from a completed group.';
          const text = 'self_id: ' + (self?.id ?? 'unavailable') + '\n' +
            (state.diagnostic ? 'DSH settlement diagnostic: ' + state.diagnostic + '\n' : '') + hits;
          return { status: 'context_lookup', text, ...(self?.id ? { self_id: self.id } : {}) };
        }
        if (state.frozen) throw Error('Penro Loop is frozen for this session. Run /penro unfreeze to resume.');
        if (state.blocked.size) throw Error('Penro replacement unavailable for this DSH session: ' + state.diagnostic);
        if (!state.hydrated || !capabilities(state)) throw Error('Penro replacement requires a DSH session with verified persistence and atomic batch support.');
        if (!writer || exec.definition?.host !== 'independent' || exec.host !== undefined || state.pending)
          throw Error('Penro replacement requires its own independent, single top-level DSH call and an unoccupied settlement slot.');
        const intent = state.core.prepareHosted(parsed.changes as Replacement[], {
          host: 'dsh', callId: writer.position.callId, assistant: writer.position.assistantId, position: writer.position,
        });
        state.pending = { intent, writer, agent: exec.agent, signal: exec.signal };
        return { status: 'prepared', prepared_id: intent.id, text: intent.text };
      },
    });

    const setFrozenAtomic = (state: SessionState, nextFrozen: boolean) => {
      const nextPayload = { ...buildPersistedPayload(state), frozen: nextFrozen };
      writePersistedState(state.directory, nextPayload);
      state.frozen = nextFrozen;
      state.persistedIssue = undefined;
      if (nextFrozen && state.pending) stop(state, state.pending, 'Penro replacement not applied: the DSH session was frozen.');
    };

    const setPresetAtomic = (state: SessionState, nextPreset: Preset) => {
      const nextPayload = { ...buildPersistedPayload(state), preset: nextPreset };
      writePersistedState(state.directory, nextPayload);
      state.preset = nextPreset;
      state.persistedIssue = undefined;
      state.core.setPreset(nextPreset);
    };

    const registerCommands = (targetCtx: Host) => {
      targetCtx.commands?.register?.({
        name: 'penro',
        description: 'Penro Loop status, preset (latest|paper-v1|experimental), or freeze|unfreeze',
        input: { hint: 'status | preset latest|paper-v1|experimental | freeze | unfreeze' },
        handler: async (invocation: Host) => {
          const agent = invocation?.agent;
          const session = agent?.session;
          if (!session) return { kind: 'error', text: 'No active session for /penro.' };
          const state = stateFor(session, agent);
          await ensureHydrated(state, session);
          const cmd = String(invocation?.rawInput ?? '').trim();
          const [verb, value] = cmd.split(/\s+/);

          if (!cmd || verb === 'status') {
            return {
              kind: 'success',
              text: `Penro Loop (${state.frozen ? 'frozen' : 'active'}) ${JSON.stringify(mergedStatusFor(state))}` +
                (state.diagnostic ? '\n' + state.diagnostic : ''),
            };
          }
          if (verb === 'freeze') {
            try {
              setFrozenAtomic(state, true);
            } catch (err) {
              return { kind: 'error', text: `Failed to persist freeze state: ${(err as Error).message}` };
            }
            return {
              kind: 'success',
              text: 'Penro Loop frozen: existing summaries remain active and all new messages will pass through untouched.',
            };
          }
          if (verb === 'unfreeze') {
            try {
              setFrozenAtomic(state, false);
            } catch (err) {
              return { kind: 'error', text: `Failed to persist unfreeze state: ${(err as Error).message}` };
            }
            return { kind: 'success', text: 'Penro Loop resumed for this session.' };
          }
          const normalized = normalizePreset(value);
          if (verb === 'preset' && normalized) {
            try {
              setPresetAtomic(state, normalized);
            } catch (err) {
              return { kind: 'error', text: `Failed to persist preset: ${(err as Error).message}` };
            }
            return { kind: 'success', text: `Penro Loop preset ${state.core.preset} active.` };
          }
          return {
            kind: 'error',
            text: 'Usage: /penro status | /penro preset latest|paper-v1|experimental | /penro freeze | /penro unfreeze',
          };
        },
      });
    };

    if (typeof ctx.inject === 'function') {
      ctx.inject(['commands'], registerCommands);
    } else {
      registerCommands(ctx);
    }

    const registerWebRoutes = (webCtx: Host) => {
      const ws = webCtx?.webServer;
      if (typeof ws?.register !== 'function') return;

      const sendJson = (res: Host, code: number, payload: unknown, extraHeaders?: Record<string, string>) => {
        const body = JSON.stringify(payload);
        res.statusCode = code;
        res.setHeader?.('Content-Type', 'application/json; charset=utf-8');
        res.setHeader?.('Cache-Control', 'no-store');
        if (extraHeaders) {
          for (const [k, v] of Object.entries(extraHeaders)) res.setHeader?.(k, v);
        }
        res.end(body);
      };

      const isOwnerPeer = (peer: Host | undefined): boolean => {
        if (!peer || !peer.principal) return true;
        return peer.principal.kind === 'owner';
      };

      const registerManaged = (def: Host) => {
        if (typeof webCtx.effect === 'function') {
          webCtx.effect(() => ws.register(def));
        } else {
          ws.register(def);
        }
      };

      registerManaged({
        kind: 'exact',
        path: '/api/penro-loop/status',
        async handler(req: Host, res: Host, peer?: Host) {
          if (!isOwnerPeer(peer)) {
            sendJson(res, 403, { error: 'Forbidden' });
            return;
          }
          if (req.method !== 'GET') {
            sendJson(res, 405, { error: 'Method not allowed' }, { Allow: 'GET' });
            return;
          }
          const parsed = new URL(req.url ?? '/', 'http://dsh.local');
          const sessionId = parsed.searchParams.get('sessionId')?.trim() ?? '';
          if (!sessionId || !isSafeSessionId(sessionId)) {
            sendJson(res, 400, { error: 'Invalid or missing sessionId' });
            return;
          }
          try {
            sendJson(res, 200, await snapshotFor(sessionId));
          } catch (err) {
            sendJson(res, 500, { error: (err as Error).message || 'Failed to read status' });
          }
        },
      });

      registerManaged({
        kind: 'exact',
        path: '/api/penro-loop/action',
        async handler(req: Host, res: Host, peer?: Host) {
          if (!isOwnerPeer(peer)) {
            sendJson(res, 403, { error: 'Forbidden' });
            return;
          }
          if (req.method !== 'POST') {
            sendJson(res, 405, { error: 'Method not allowed' }, { Allow: 'POST' });
            return;
          }
          const chunks: Buffer[] = [];
          let total = 0;
          try {
            for await (const chunk of req as AsyncIterable<Buffer | string>) {
              const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
              total += buf.length;
              if (total > 8192) {
                sendJson(res, 413, { error: 'Payload too large' });
                return;
              }
              chunks.push(buf);
            }
          } catch {
            sendJson(res, 400, { error: 'Failed to read request body' });
            return;
          }
          let body: Host;
          try {
            body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          } catch {
            sendJson(res, 400, { error: 'Invalid JSON body' });
            return;
          }
          const sessionId = typeof body?.sessionId === 'string' ? body.sessionId.trim() : '';
          const action = typeof body?.action === 'string' ? body.action : '';
          if (!sessionId || !isSafeSessionId(sessionId)) {
            sendJson(res, 400, { error: 'Invalid or missing sessionId' });
            return;
          }
          const liveSession = ctx.sessions?.get?.(sessionId);
          let state = sessions.get(sessionId);
          if (liveSession && state?.session !== liveSession) state = stateFor(liveSession);
          let dir: string;
          try {
            dir = state ? state.directory : resolveDirForSession(sessionId);
          } catch {
            sendJson(res, 400, { error: 'Invalid sessionId' });
            return;
          }
          // Do not create brand-new directories on disk for arbitrary unknown sessionIds.
          if (!state && !liveSession && !existsSync(dir)) {
            sendJson(res, 404, { error: 'Session not found' });
            return;
          }

          if (action === 'freeze' || action === 'unfreeze') {
            const nextFrozen = action === 'freeze';
            try {
              if (state) {
                setFrozenAtomic(state, nextFrozen);
              } else {
                const existing = readPersistedState(dir);
                writePersistedState(dir, { ...existing, frozen: nextFrozen });
              }
              sendJson(res, 200, await snapshotFor(sessionId));
            } catch (err) {
              sendJson(res, 500, { error: (err as Error).message || 'Failed to update freeze state' });
            }
            return;
          }

          const nextPreset = normalizePreset(body?.preset);
          if (action === 'preset' && nextPreset) {
            try {
              if (state) {
                setPresetAtomic(state, nextPreset);
              } else {
                const existing = readPersistedState(dir);
                writePersistedState(dir, { ...existing, preset: nextPreset });
              }
              sendJson(res, 200, await snapshotFor(sessionId));
            } catch (err) {
              sendJson(res, 500, { error: (err as Error).message || 'Failed to update preset' });
            }
            return;
          }

          sendJson(res, 400, { error: 'Unsupported action' });
        },
      });
    };

    if (typeof ctx.inject === 'function') {
      ctx.inject(['webServer'], registerWebRoutes);
    } else {
      registerWebRoutes(ctx);
    }
  };

  return {
    name: PLUGIN_SOURCE_KIND,
    inject: ['tools', 'systemPrompt', 'sessions'] as const,
    apply,
  };
}

export const name = PLUGIN_SOURCE_KIND;
export const inject = ['tools', 'systemPrompt', 'sessions'] as const;
const defaultPlugin = createDshPlugin();
export const apply = defaultPlugin.apply;
export default defaultPlugin;
