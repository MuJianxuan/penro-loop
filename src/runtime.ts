import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { receiptMessage, replacementReceipt } from './prompts.ts';
import type { HostedBinding, HostedIntent, HostedReady, ManagedAdoption } from './managed-records.ts';
import { resolve } from 'node:path';
import {
  currentIds,
  groupMessages,
  isComplete,
  editAllowed,
  editOutputs,
  protectedRequestIds,
  messageIdentity,
  messageSlices,
  replayEdits,
  selectRange,
  sourceMessages,
  type Edit,
  type HostReplay,
  type Message,
  type Node,
  type State,
} from './messages.ts';
import { Storage } from './storage.ts';
import { readPoint, retainedState, type HistoryPoint } from './history.ts';

export interface Change {
  start_id: string;
  end_id: string;
  replacement_file?: string | null;
  replacement_markdown?: string;
}

const hostIdentity = (id: string) => JSON.stringify([id, '']);
const hash = (value: unknown) => createHash('sha256').update(JSON.stringify(value)).digest('hex');

function factKey(node: Node): string {
  const { commit: _, ...fact } = node;
  return hash(fact);
}

export interface PreparedReplace {
  messages: Node[];
  commit: string;
  changes: Edit[];
}

export interface LegacyReceiptBatch {
  receipt: string;
  assistant: string;
  self: string;
  edits: Edit[];
}

export class Runtime {
  readonly storage: Storage;
  nextSummaryId(offset: number) {
    return `x${String(Math.max(this.state.nextId, this.storage.minNextId()) + offset).padStart(6, '0')}`;
  }
  private state: State;
  private readonly workspace: string;
  private host?: HostReplay;
  private nativeBinding?: { key: string; sources: [string, string][] };
  private warnings = new Map<string, string>();
  private warned = new Set<string>();
  private readonly fingerprints = new WeakMap<Node, { raw?: string; canonical?: string }>();
  private readonly prepared = new WeakMap<
    object,
    { commit: string; candidate: State; summaries: Node[]; changeCount: number; expectedActive?: string }
  >();

  constructor(session: string, directory: string, workspace: string) {
    this.storage = new Storage(directory);
    this.workspace = workspace;
    this.state = this.storage.load(session);
    const issue = this.storage.cacheIssue();
    if (issue) this.reportDegraded('active.json', issue);
  }

  setHostContext(host?: HostReplay): void {
    this.host = host
      ? { strict: host.strict, scope: host.scope ? { branch: [...host.scope.branch], boundary: host.scope.boundary } : undefined }
      : undefined;
  }

  private context(): HostReplay | undefined {
    return this.host ?? (this.state.strict ? { strict: true, scope: this.state.scope } : undefined);
  }

  isPoisoned(): boolean {
    return this.storage.isPoisoned();
  }

  reportDegraded(key: string, message: string): void {
    const cleaned = message.replace(/\.\.(?=\s|$)/g, '.');
    const marker = `${key}\u0000${cleaned}`;
    if (this.warned.has(marker)) return;
    this.warned.add(marker);
    this.warnings.set(key, cleaned);
  }

  drainWarnings(): string[] {
    const out = [...this.warnings.values()];
    this.warnings.clear();
    this.warned.clear();
    return out;
  }

  private collectStorageIssue(): void {
    const issue = this.storage.cacheIssue();
    if (issue) this.reportDegraded('active.json', issue);
  }

  private viewOf(state: State, replay?: HostReplay): Node[] {
    return structuredClone(
      currentIds(state, replay).map((id) => {
        const node = state.nodes[id];
        if (!node) throw Error(`Unknown message node: ${id}`);
        return node.text === undefined ? node : { ...node, commit: state.commit };
      }),
    );
  }

  /** Host supplies its current messages, with stable message identities. */
  sync(messages: Message[], consumedCalls: ReadonlySet<string> = new Set()): Node[] {
    const replay = this.context();
    const strict = Boolean(replay?.strict);
    const state = this.state;
    const candidateNodes = { ...state.nodes };
    const excluded = new Set(state.origin?.excludedParts ?? []);
    const pendingExcluded = new Set<string>();
    messages = messages.flatMap(messageSlices).filter((message) => {
      const call = message.calls?.[0];
      if (call) {
        if (excluded.has(messageIdentity(message))) {
          pendingExcluded.add(call);
          return false;
        }
        pendingExcluded.delete(call);
      }
      return !(message.resultFor && pendingExcluded.delete(message.resultFor));
    });
    const replayResult = replayEdits(state, replay);
    const visibleIds = replayResult.ids;
    const canonicalKey = (group: Message[]) =>
      JSON.stringify(
        group.map((message) => {
          const clean: Record<string, unknown> = {};
          for (const key of Object.keys(message).sort()) {
            const value = (message as unknown as Record<string, unknown>)[key];
            if (value === undefined) continue;
            if (key === 'calls' && Array.isArray(value) && value.length === 0) continue;
            clean[key] = value;
          }
          return clean;
        }),
      );
    const rawKeyOf = (node: Node) => {
      let cache = this.fingerprints.get(node);
      if (!cache) {
        cache = {};
        this.fingerprints.set(node, cache);
      }
      if (cache.raw === undefined) cache.raw = JSON.stringify(node.messages);
      return cache.raw;
    };
    const canonicalOf = (node: Node) => {
      let cache = this.fingerprints.get(node);
      if (!cache) {
        cache = {};
        this.fingerprints.set(node, cache);
      }
      if (cache.canonical === undefined) cache.canonical = canonicalKey(node.messages!);
      return cache.canonical;
    };
    const known = new Map<string, string>();
    const canonicalKnown = new Map<string, string>();
    const preference: string[] = [];
    const preferred = new Set<string>();
    const pushPreference = (id: string) => {
      if (preferred.has(id)) return;
      preferred.add(id);
      preference.push(id);
    };
    for (const id of visibleIds) pushPreference(id);
    for (const edit of replayResult.edits) {
      for (const source of edit.sources) pushPreference(source);
      for (const id of editOutputs(edit)) pushPreference(id);
    }
    for (const id of state.base) pushPreference(id);
    for (const id of preference) {
      const node = state.nodes[id];
      if (node?.messages) {
        const key = rawKeyOf(node);
        if (!known.has(key)) known.set(key, id);
      }
    }
    for (const node of Object.values(state.nodes)) {
      if (!node.messages) continue;
      const key = rawKeyOf(node);
      if (!known.has(key)) known.set(key, node.id);
    }
    for (const id of preference) {
      const node = state.nodes[id];
      if (!node?.messages) continue;
      const key = canonicalOf(node);
      if (!canonicalKnown.has(key)) canonicalKnown.set(key, id);
    }
    for (const node of Object.values(state.nodes)) {
      if (!node.messages) continue;
      const key = canonicalOf(node);
      if (!canonicalKnown.has(key)) canonicalKnown.set(key, node.id);
    }
    const covered = new Set<string>();
    for (const message of messages) {
      if (!message.replacement) continue;
      for (const source of sourceMessages(state, message.replacement)) covered.add(messageIdentity(source));
    }
    const base: string[] = [];
    const added: Node[] = [];
    let nextId = Math.max(state.nextId, this.storage.minNextId());
    const filtered = messages.flatMap(messageSlices).filter((m) => m.replacement || !covered.has(messageIdentity(m)));
    for (const group of groupMessages(filtered, consumedCalls)) {
      if (group[0].replacement) {
        base.push(group[0].replacement);
        continue;
      }
      const key = JSON.stringify(group);
      let id = known.get(key) ?? canonicalKnown.get(canonicalKey(group));
      if (!id) {
        let prefix: Node | undefined;
        const seenCandidates = new Set<string>();
        for (const list of [visibleIds, state.base, Object.keys(state.nodes)]) {
          for (const nodeId of list) {
            if (seenCandidates.has(nodeId)) continue;
            seenCandidates.add(nodeId);
            const node = state.nodes[nodeId];
            if (
              node?.messages &&
              node.complete === false &&
              node.messages.length < group.length &&
              node.messages.every((message, index) => JSON.stringify(message) === JSON.stringify(group[index]))
            ) {
              prefix = node;
              break;
            }
          }
          if (prefix) break;
        }
        if (prefix) {
          id = prefix.id;
          const upgraded: Node = {
            id,
            messages: structuredClone(group),
            sources: [],
            complete: isComplete(group),
          };
          candidateNodes[id] = upgraded;
          added.push(upgraded);
        }
      }
      if (!id) {
        id = `r${String(nextId++).padStart(6, '0')}`;
        const node: Node = {
          id,
          messages: structuredClone(group),
          sources: [],
          complete: isComplete(group),
        };
        if (candidateNodes[id]) throw Error(`Message id collision: ${id}`);
        candidateNodes[id] = node;
        added.push(node);
      }
      base.push(id);
    }
    const baseChanged = base.length !== state.base.length || base.some((id, index) => id !== state.base[index]);
    const changed = added.length > 0 || baseChanged || nextId !== state.nextId;
    const scope = replay?.scope ? { branch: [...replay.scope.branch], boundary: replay.scope.boundary } : undefined;
    const nativeKeys = this.storage.allNativeKeys();
    if (!changed) {
      const metaChanged =
        (strict && !state.strict) ||
        JSON.stringify(scope ?? null) !== JSON.stringify(state.scope ?? null);
      let nextState: State = metaChanged ? { ...state, strict: strict || state.strict, scope } : state;
      const merged = [...new Set([...(nextState.nativeKeys ?? []), ...nativeKeys])];
      const previous = state.nativeKeys ?? [];
      const nativeChanged =
        merged.length !== previous.length || merged.some((key, index) => key !== previous[index]);
      if (nativeChanged && merged.length) nextState = { ...nextState, nativeKeys: merged };
      if (
        metaChanged ||
        nativeChanged ||
        !this.storage.hasLiveState() ||
        !this.storage.cacheCurrent(nextState.session)
      ) {
        this.state = nextState;
        this.storage.publish(nextState);
        this.collectStorageIssue();
      }
      return this.viewOf(this.state, replay);
    }
    const candidate: State = {
      ...state,
      nodes: candidateNodes,
      base,
      nextId,
      strict: strict || state.strict,
      scope,
      ...(nativeKeys.length || state.nativeKeys?.length
        ? { nativeKeys: [...new Set([...(state.nativeKeys ?? []), ...nativeKeys])] }
        : {}),
    };
    this.storage.append(candidate, added);
    this.state = candidate;
    this.collectStorageIssue();
    return this.viewOf(candidate, replay);
  }

  /** Anchor the correction at the current tail, leaving earlier summaries byte-for-byte intact. */
  prepareCorrection(target: string, text: string, callId?: string): PreparedReplace {
    const tail = this.view().at(-1);
    if (!tail) throw Error('No correction anchor');
    const body = `Correction to ${target}: ${text}`;
    if (callId)
      return this.prepare(
        [{ start_id: tail.id, end_id: '@end', replacement_markdown: body }],
        undefined,
        undefined,
        callId,
        '',
        false,
        undefined,
        target,
      );
    if (!tail.complete) throw Error('Finish pending tools before correcting a summary');
    const candidate = structuredClone(this.state);
    candidate.nextId = Math.max(candidate.nextId, this.storage.minNextId());
    const order = candidate.nextId++;
    const id = `x${String(order).padStart(6, '0')}`;
    const node: Node = { id, text: body, complete: true, sources: [] };
    candidate.nodes[id] = node;
    const replay = this.context();
    const boundary = replay?.scope?.boundary ?? replay?.scope?.branch.at(-1);
    const edit: Edit = {
      sources: [tail.id],
      replacement: id,
      order,
      insertAfter: true,
      ...(replay?.strict && boundary ? { branch: boundary } : {}),
      ...(replay?.strict ? { target } : {}),
    };
    candidate.edits.push(edit);
    if (replay?.strict) {
      candidate.strict = true;
      candidate.scope = replay.scope ? { branch: [...replay.scope.branch], boundary: replay.scope.boundary } : undefined;
    }
    return this.registerPrepared(candidate, [node], [edit], 1);
  }

  appendCorrection(target: string, text: string, callId?: string) {
    return this.commitPrepared(this.prepareCorrection(target, text, callId));
  }

  private commitAdopted(candidate: State, summaries: Node[], managed?: ManagedAdoption): string {
    const commit = this.storage.commit(candidate, summaries, { adopt: true, managed });
    const saved = this.storage.readVersion(commit);
    this.state = saved;
    if (!this.state.nativeKeys?.length) delete this.state.nativeKeys;
    this.collectStorageIssue();
    return commit;
  }

  private resolvePrepared(prepared: PreparedReplace) {
    const internal = this.prepared.get(prepared);
    if (!internal) throw new Error('Prepared replacement is stale: unknown or already committed.');
    if (internal.commit !== this.storage.nextVersionId() || internal.expectedActive !== this.storage.activeVersion())
      throw new Error('Prepared replacement is stale: archive state changed before commit.');
    return internal;
  }

  assertPrepared(prepared: PreparedReplace): void {
    this.resolvePrepared(prepared);
  }

  commitPrepared(prepared: PreparedReplace): { messages: Node[]; commit: string; changes: Edit[] } {
    const internal = this.resolvePrepared(prepared);
    this.prepared.delete(prepared);
    const commit = this.commitAdopted(internal.candidate, internal.summaries);
    const changes = structuredClone(this.state.edits.slice(-internal.changeCount));
    return { messages: this.view(), commit, changes };
  }

  replace(
    changes: Change[],
    omittedCall?: string,
    activeCall?: string,
    receiptSuffix = '',
    rejectIdenticalSummary = false,
    explicitPreparation?: boolean,
    correctionTarget?: string,
  ): { messages: Node[]; commit: string; changes: Edit[] } {
    const prepared = this.prepare(
      changes,
      undefined,
      omittedCall,
      activeCall,
      receiptSuffix,
      rejectIdenticalSummary,
      explicitPreparation,
      correctionTarget,
    );
    return this.commitPrepared(prepared);
  }

  prepare(
    changes: Change[],
    hostKey?: string,
    omittedCall?: string,
    activeCall?: string,
    receiptSuffix = '',
    rejectIdenticalSummary = false,
    explicitPreparation?: boolean,
    correctionTarget?: string,
  ): PreparedReplace {
    if (!changes.length)
      throw new Error(
        'Replacement not applied: changes is empty. Provide at least one change. Current context unchanged.',
      );
    const replay = this.context();
    const strict = Boolean(replay?.strict);
    const current = currentIds(this.state, replay);
    // The executing replacement is the sole permitted incomplete endpoint. No sibling
    // business call may be swallowed to make a tool block appear complete.
    const tail = current.at(-1);
    if (activeCall) {
      if (!changes.some((change) => change.end_id === '@end')) {
        throw new Error(
          'Replacement not applied: include a range ending at @end, including this replacement call. Current context unchanged.',
        );
      }
      const messages = tail ? this.state.nodes[tail]?.messages : undefined;
      if (
        !messages ||
        messages.length !== 1 ||
        messages[0].calls?.length !== 1 ||
        messages[0].calls[0] !== activeCall ||
        this.state.nodes[tail!].complete
      ) {
        throw new Error(
          'Replacement not applied: execute penro_context alone after other tools finish; its current call must be the last message. Current context unchanged.',
        );
      }
    }
    const used = new Set<string>();
    const prepared = changes.map((change, index) => {
      try {
        const end =
          change.end_id === '@end'
            ? activeCall
              ? tail
              : current.findLast((id) => this.state.nodes[id].complete)
            : change.end_id;
        if (end === undefined)
          throw new Error(
            'end_id="@end" has no completed node to select. Only completed nodes in the current index can be replaced.',
          );
        const sources = selectRange(current, change.start_id, end);
        for (const id of sources) {
          if (used.has(id))
            throw new Error(
              `Selected node ${JSON.stringify(id)} also belongs to an earlier change. Choose non-overlapping ranges.`,
            );
          if (!this.state.nodes[id].complete && !(activeCall && id === tail && change.end_id === '@end'))
            throw new Error(
              `Selected node ${JSON.stringify(id)} is not a complete tool-call/result group. Use find to select complete groups.`,
            );
          used.add(id);
        }
        const hasFile = change.replacement_file !== undefined;
        // Some tool clients emit an empty unused string alongside the chosen file.
        const hasText =
          change.replacement_markdown !== undefined &&
          !(hasFile && change.replacement_markdown.trim() === '');
        if (hasFile === hasText) {
          throw new Error(
            hasFile
              ? 'Both replacement_file and replacement_markdown were supplied. Supply only one.'
              : 'No replacement input was supplied. Provide replacement_file, replacement_markdown, or replacement_file=null for deletion.',
          );
        }
        let text: string | null;
        if (hasText) {
          text = change.replacement_markdown!;
        } else if (change.replacement_file === null) {
          text = null;
        } else {
          text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(
            readFileSync(resolve(this.workspace, change.replacement_file!)),
          );
        }
        if (text !== null && !text.trim()) {
          const input = hasText
            ? 'replacement_markdown'
            : `replacement_file=${JSON.stringify(change.replacement_file)}`;
          throw new Error(
            `${input} is empty. Write a nonempty summary, or use replacement_file=null to delete.`,
          );
        }
        return {
          sources,
          text,
          selfConsume: Boolean(
            activeCall && change.end_id === '@end' && tail && sources.includes(tail),
          ),
        };
      } catch (error) {
        // Only preparation failures are known to leave the active context unchanged.
        const reason = error instanceof Error ? error.message : String(error);
        throw new Error(
          `Replacement not applied (changes[${index}]): ${reason}\nCurrent context unchanged. Current representation: ${resolve(this.storage.directory, 'active.json')}`,
          { cause: error },
        );
      }
    });
    if (rejectIdenticalSummary) {
      const ordinary = prepared.filter((_p, i) => changes[i].end_id !== '@end');
      const changesContent = ordinary.some(
        (p) => p.text === null || p.sources.length !== 1 || this.state.nodes[p.sources[0]].text !== p.text,
      );
      if (!changesContent)
        throw new Error(
          'Replacement not applied: each ordinary change resubmits exactly the same body for a single current summary. No retained content would change; only preparation would be removed. Current context is unchanged. Continue the user task; do not cosmetically rewrite the summary just to bypass this check.',
        );
    }
    const candidate = structuredClone(this.state);
    candidate.nextId = Math.max(candidate.nextId, this.storage.minNextId());
    if (omittedCall) candidate.omittedCalls = [...(candidate.omittedCalls ?? []), omittedCall];
    const boundary = replay?.scope?.boundary ?? replay?.scope?.branch.at(-1);
    const batchId = 'b' + String(candidate.nextId);
    const summaries: Node[] = [];
    const businessOrders: number[] = [];
    for (const { sources, text, selfConsume } of prepared) {
      const order = candidate.nextId++;
      if (!selfConsume) businessOrders.push(order);
      let replacement: string | null = null;
      if (text !== null) {
        replacement = `x${String(order).padStart(6, '0')}`;
        candidate.nodes[replacement] = { id: replacement, text, sources, complete: true, hostKey };
        summaries.push(candidate.nodes[replacement]);
      }
      const edit: Edit = { sources, replacement, order, batch: batchId };
      if (strict) {
        if (boundary) edit.branch = boundary;
        if (correctionTarget) edit.target = correctionTarget;
      }
      candidate.edits.push(edit);
    }
    if (activeCall)
      candidate.receipts = {
        ...candidate.receipts,
        [activeCall]:
          replacementReceipt(
            candidate.edits.slice(-changes.length),
            explicitPreparation === undefined ? undefined : changes.length - 1,
            explicitPreparation === true,
          ) + receiptSuffix,
      };
    if (strict) {
      candidate.strict = true;
      candidate.scope = replay?.scope
        ? { branch: [...replay.scope.branch], boundary: replay.scope.boundary }
        : undefined;
    }
    if (activeCall)
      candidate.receiptMeta = {
        ...(candidate.receiptMeta ?? {}),
        [activeCall]: {
          ...(strict && boundary ? { branch: boundary } : {}),
          ...(correctionTarget ? { target: correctionTarget } : {}),
        },
      };
    if (candidate.receiptMeta && activeCall)
      candidate.receiptMeta[activeCall] = {
        ...candidate.receiptMeta[activeCall],
        batch: batchId,
        ...(businessOrders.length ? { orders: businessOrders } : {}),
      };
    const nativeKeys = [...new Set([...(candidate.nativeKeys ?? []), ...this.storage.allNativeKeys()])];
    if (nativeKeys.length) candidate.nativeKeys = nativeKeys;
    else delete candidate.nativeKeys;
    return this.registerPrepared(candidate, summaries, candidate.edits.slice(-changes.length), changes.length);
  }

  private registerPrepared(
    candidate: State,
    summaries: Node[],
    changes: Edit[],
    changeCount: number,
  ): PreparedReplace {
    const commit = this.storage.nextVersionId();
    const prepared: PreparedReplace = {
      messages: structuredClone(
        currentIds(candidate, this.context()).map((id) => {
          const node = candidate.nodes[id];
          return node.text === undefined ? node : { ...node, commit };
        }),
      ),
      commit,
      changes: structuredClone(changes),
    };
    this.prepared.set(prepared, {
      commit,
      candidate,
      summaries,
      changeCount,
      expectedActive: this.storage.activeVersion(),
    });
    return prepared;
  }

  describeHosted(prepared: PreparedReplace, binding: HostedBinding, id: string): HostedIntent {
    const internal = this.resolvePrepared(prepared);
    const self = this.view().at(-1);
    const assistant = self?.messages?.[0];
    const changes = prepared.changes;
    const selfEdits = changes.filter((edit) => self && edit.sources.includes(self.id));
    if (!self || self.complete || self.messages?.length !== 1 || !assistant ||
        assistant.id !== binding.assistant || assistant.role !== 'assistant' ||
        assistant.calls?.length !== 1 || assistant.calls[0] !== binding.callId ||
        selfEdits.length !== 1 || selfEdits[0].sources.length !== 1)
      throw Error('Cannot bind the staged replacement to the current top-level call. Context unchanged.');
    const receipt = internal.candidate.receipts?.[binding.callId];
    if (!receipt || !this.context()?.strict) throw Error('Cannot stage replacement without a strict host projection.');
    const facts = Object.fromEntries(changes.flatMap((edit) => [...edit.sources, ...(edit.target ? [edit.target] : [])])
      .filter((source) => source !== self.id)
      .map((source) => [source, factKey(this.state.nodes[source])]));
    return {
      ...binding, id, session: this.state.session, expectedActive: internal.expectedActive,
      self: self.id, assistantHash: hash(assistant), facts,
      changes: structuredClone(changes), summaries: structuredClone(internal.summaries), receipt,
      ...(binding.host === 'pi' ? { receiptNode: `x${String(internal.candidate.nextId).padStart(6, '0')}` } : {}),
      text: `Penro replacement prepared (${id}). Adoption depends on the host's final result.`,
    };
  }

  private hostedCandidate(intent: HostedIntent, ready: HostedReady, requireLive: boolean): State {
    if (this.storage.activeVersion() !== intent.expectedActive)
      throw Error('Replacement baseline changed before host settlement. Context unchanged.');
    const replay = this.context();
    if (requireLive && (!replay?.strict || (intent.host === 'pi' &&
        (!ready.boundary || !replay.scope?.branch.includes(ready.boundary)))))
      throw Error('The final result is no longer on the active host branch. Context unchanged.');
    const state = this.state;
    const nodes = { ...state.nodes };
    for (const [source, key] of Object.entries({ ...intent.facts, [intent.self]: ready.selfFact })) {
      const current = nodes[source];
      if (current && factKey(current) === key) continue;
      const archived = !requireLive && !current ? this.storage.fact(key) : undefined;
      if (!archived || archived.id !== source || !archived.complete)
        throw Error(`Replacement source changed before settlement: ${source}. Context unchanged.`);
      nodes[source] = archived;
    }
    for (const summary of intent.summaries) {
      if (Object.hasOwn(nodes, summary.id)) throw Error(`Staged summary ID conflict: ${summary.id}. Context unchanged.`);
      nodes[summary.id] = summary;
    }
    if (intent.receiptNode) {
      const id = intent.receiptNode;
      if (Object.hasOwn(nodes, id)) throw Error(`Staged receipt ID conflict: ${id}. Context unchanged.`);
      nodes[id] = {
        id, complete: true, sources: [intent.self], receiptFrom: ready.result,
        messages: [{ id: `receipt:${intent.id}`, role: 'user', content: receiptMessage(intent.receipt), receipt: true }],
      };
    }
    const changes = intent.changes.map((edit): Edit => {
      const { branch: _, ...change } = edit;
      return {
        ...change,
        managed: intent.id,
        ...(ready.boundary ? { branch: ready.boundary } : {}),
        ...(intent.receiptNode && edit.sources.includes(intent.self) ? { receiptNode: intent.receiptNode } : {}),
      };
    });
    const candidate: State = {
      ...state, nodes, edits: [...state.edits, ...changes],
      nextId: Math.max(state.nextId, this.storage.minNextId()),
      strict: true, scope: replay?.scope,
    };
    if (requireLive) {
      const preceding = currentIds(state, replay).map((id) => state.nodes[id]);
      const protectedIds = protectedRequestIds(preceding);
      if (changes.some((edit) => edit.sources.some((id) => protectedIds.has(id))))
        throw Error('A replacement source now contains the latest user request. Context unchanged.');
      const applied = replayEdits(candidate, replay).edits.filter((edit) => edit.managed === intent.id);
      if (applied.length !== changes.length)
        throw Error('The complete replacement batch no longer fits the live projection. Context unchanged.');
    }
    return candidate;
  }

  previewHosted(intent: HostedIntent, result: string, boundary?: string) {
    const self = this.state.nodes[intent.self];
    const [assistant, response] = self?.messages ?? [];
    if (!self?.complete || self.messages?.length !== 2 || !assistant || !response ||
        hash(assistant) !== intent.assistantHash || response.id !== result ||
        response.role !== 'toolResult' || response.resultFor !== intent.callId || response.isError === true ||
        !((typeof response.content === 'string' && response.content === intent.text) ||
          (Array.isArray(response.content) && response.content.length === 1 &&
            response.content[0].type === 'text' && response.content[0].text === intent.text)))
      throw Error('The final host result did not confirm the prepared replacement. Context unchanged.');
    const ready: HostedReady = { result, boundary, selfFact: factKey(self) };
    const candidate = this.hostedCandidate(intent, ready, true);
    return { ready, changes: structuredClone(candidate.edits.slice(-intent.changes.length)), messages: this.viewOf(candidate) };
  }

  commitHosted(intent: HostedIntent, ready: HostedReady) {
    const candidate = this.hostedCandidate(intent, ready, intent.host === 'pi');
    const commit = this.commitAdopted(candidate, intent.summaries, { action: 'commit', id: intent.id });
    return { messages: this.view(), changes: structuredClone(candidate.edits.slice(-intent.changes.length)), commit, receipt: intent.receipt };
  }

  quarantineHosted(id: string, reason: string): void {
    const candidate = { ...this.state, edits: this.state.edits.filter((edit) => edit.managed !== id) };
    this.commitAdopted(candidate, [], { action: 'quarantine', id, reason });
  }

  private legacyReceiptBatch(callId: string, edits: Edit[]): LegacyReceiptBatch | undefined {
    const receipt = this.state.receipts?.[callId];
    const selfEdit = edits.at(-1);
    if (typeof receipt !== 'string' || !receipt || !selfEdit || selfEdit.sources.length !== 1 ||
        edits.some((edit) => edit.managed !== undefined || edit.receiptNode !== undefined)) return;
    const self = selfEdit.sources[0];
    const assistant = this.state.nodes[self]?.messages?.[0];
    if (assistant?.role === 'assistant' && assistant.calls?.length === 1 && assistant.calls[0] === callId)
      return { receipt, assistant: assistant.id, self, edits };
  }

  legacyReceiptBatches(): Map<string, LegacyReceiptBatch> {
    const batches = new Map<string, Edit[]>();
    const metadata = Object.entries(this.state.receiptMeta ?? {}).filter(([, meta]) => meta.batch);
    if (!metadata.length) return new Map();
    const wanted = new Set(metadata.map(([, meta]) => meta.batch));
    for (const edit of this.state.edits) {
      if (edit.batch === undefined || !wanted.has(edit.batch)) continue;
      const batch = batches.get(edit.batch);
      if (batch) batch.push(edit);
      else batches.set(edit.batch, [edit]);
    }
    const legacy = new Map<string, LegacyReceiptBatch>();
    for (const [callId, meta] of metadata) {
      const batch = this.legacyReceiptBatch(callId, batches.get(meta.batch!) ?? []);
      if (batch) legacy.set(callId, structuredClone(batch));
    }
    return legacy;
  }

  quarantineLegacy(callId: string, assistant: string): boolean {
    const batch = this.state.receiptMeta?.[callId]?.batch;
    if (!batch || this.legacyReceiptBatch(callId, this.state.edits.filter((edit) => edit.batch === batch))?.assistant !== assistant)
      return false;
    const receipts = { ...this.state.receipts }, receiptMeta = { ...this.state.receiptMeta };
    delete receipts[callId];
    delete receiptMeta[callId];
    this.commitAdopted({ ...this.state, receipts, receiptMeta, edits: this.state.edits.filter((edit) => edit.batch !== batch) }, []);
    return true;
  }

  adopt(commit: string): void {
    const saved = this.storage.readVersion(commit);
    this.storage.activate(commit);
    this.state = saved;
    if (!this.state.nativeKeys?.length) delete this.state.nativeKeys;
    this.collectStorageIssue();
  }

  get receipts(): Readonly<Record<string, string>> {
    return { ...(this.state.receipts ?? {}) };
  }

  get receiptMeta(): Readonly<Record<string, { branch?: string; target?: string; batch?: string; orders?: number[] }>> {
    return structuredClone(this.state.receiptMeta ?? {});
  }

  hasNativeKey(key: string): boolean {
    return this.storage.hasNativeKey(key) || Boolean(this.state.nativeKeys?.includes(key));
  }

  recordNativeKey(key: string): void {
    if (this.hasNativeKey(key)) return;
    const keys = [...new Set([...(this.state.nativeKeys ?? []), ...this.storage.allNativeKeys(), key])];
    const candidate = { ...this.state, nativeKeys: keys };
    this.storage.publish(candidate);
    this.state = candidate;
    this.collectStorageIssue();
  }

  isStrictHost(): boolean {
    return Boolean(this.context()?.strict);
  }

  receiptCommit(callId: string): string | undefined {
    return this.storage.receiptCommit(callId);
  }

  receiptActive(callId: string): boolean {
    const replay = this.context();
    const meta = this.state.receiptMeta?.[callId];
    if (replay?.strict) {
      const branch = meta?.branch;
      if (branch && !replay.scope?.branch.includes(branch)) return false;
    }
    if (!meta?.orders?.length) return true;
    const targetOrders = new Set(meta.orders);
    if (meta.orders.some((order) => !this.state.edits.some((edit) => edit.order === order))) return false;
    let lastIndex = -1;
    const targetBatches = new Set<string>();
    for (let i = 0; i < this.state.edits.length; i++) {
      const edit = this.state.edits[i];
      if (!targetOrders.has(edit.order)) continue;
      lastIndex = i;
      if (edit.batch !== undefined) targetBatches.add(edit.batch);
    }
    if (lastIndex < 0) return false;
    const prefix: Edit[] = [];
    for (let i = 0; i < this.state.edits.length; i++) {
      const edit = this.state.edits[i];
      if (i <= lastIndex || (edit.batch !== undefined && targetBatches.has(edit.batch))) prefix.push(edit);
    }
    const targets = prefix.filter((edit) => targetOrders.has(edit.order));
    if (targets.length !== meta.orders.length) return false;
    const replayed = replayEdits({ ...this.state, edits: prefix }, replay);
    const appliedOrders = new Set(replayed.edits.map((e) => e.order));
    const visibleIds = new Set(replayed.ids);
    return targets.every(
      (e) => appliedOrders.has(e.order) && (e.replacement == null || visibleIds.has(e.replacement)),
    );
  }

  get omittedCalls(): readonly string[] {
    return this.state.omittedCalls ?? [];
  }

  view(): Node[] {
    return this.viewOf(this.state, this.context());
  }

  historicalNode(id: string): Node | undefined {
    const node = this.state.nodes[id];
    return node ? structuredClone(node) : undefined;
  }

  summaryIndex(): { id: string; file: string; sources: string[] }[] {
    return Object.values(this.state.nodes)
      .filter((n) => n.text !== undefined)
      .map((n) => ({ id: n.id, file: `representations/${n.id}.md`, sources: [...n.sources] }));
  }

  sources(id: string): Message[] {
    return structuredClone(sourceMessages(this.state, id));
  }

  replacementFor(hostKey: string): string | undefined {
    const candidates = Object.values(this.state.nodes).filter((node) => node.hostKey === hostKey);
    const replay = this.context();
    if (!replay?.strict) return candidates[0]?.id;
    const visible = new Set(currentIds(this.state, replay));
    for (const node of candidates) {
      if (visible.has(node.id)) return node.id;
      const edit = this.state.edits.find((candidate) => candidate.replacement === node.id);
      if (edit && editAllowed(edit, replay)) return node.id;
    }
    return undefined;
  }

  resolveHostReplacement(
    hostKey: string,
    options?: { summary?: string; retainedIds?: ReadonlySet<string> },
  ): string | undefined {
    const replay = this.context();
    if (!replay?.strict) return this.replacementFor(hostKey);
    const state = this.state;
    const stripDir = (text: string) =>
      text.replace(/\n?<penro_directory>\n[\s\S]*?\n<\/penro_directory>$/, '');
    const retained = new Set([...(options?.retainedIds ?? [])].map(hostIdentity));
    const valid = (node: Node): boolean => {
      if (node.text === undefined) return false;
      if (options?.summary !== undefined && stripDir(node.text) !== stripDir(options.summary)) return false;
      const edit = state.edits.find((candidate) => candidate.replacement === node.id);
      if (edit?.branch && !replay.scope?.branch.includes(edit.branch) && !state.base.includes(node.id))
        return false;
      const srcs = sourceMessages(state, node.id);
      if (!srcs.length) return false;
      for (const source of srcs) if (retained.has(messageIdentity(source))) return false;
      return true;
    };
    const exact = Object.values(state.nodes).filter((node) => node.hostKey === hostKey && valid(node));
    if (exact.length) return exact[0].id;
    const match = /^(.*):(\d+)$/.exec(hostKey);
    if (match && match[2] !== '0') {
      const legacyKey = match[1] + ':0';
      const legacy = Object.values(state.nodes).filter((node) => {
        if (node.hostKey !== legacyKey || !valid(node)) return false;
        for (const source of sourceMessages(state, node.id)) {
          const m = /^(.*):(\d+)$/.exec(source.id);
          if (!m || !replay.scope?.branch.includes(m[1])) return false;
        }
        return true;
      });
      if (legacy.length) return legacy[0].id;
    }
    return undefined;
  }

  /** Map a host-selected region onto whole nodes in the effective list. */
  project(messages: Message[]): Node[] {
    const selected = new Set(messages.flatMap(messageSlices).map(messageIdentity));
    messages
      .filter((m) => m.replacement)
      .forEach((m) => {
        sourceMessages(this.state, m.replacement!).forEach((source) => selected.add(messageIdentity(source)));
      });
    return this.view().filter((node) => {
      const sources = sourceMessages(this.state, node.id);
      const contains = (message: Message) => selected.has(messageIdentity(message));
      if (node.messages && sources.some(contains) && !sources.every(contains)) {
        throw new Error(
          'Host compaction boundary cuts a contiguous tool block; retain the entire block or select all of it.',
        );
      }
      return node.messages ? sources.every(contains) : sources.some(contains);
    });
  }

  /** Strict Pi native checkpoint binding against original pre-compaction base slots. */
  adoptNative(saved: {
    key: string;
    summary: string;
    prefixIds: string[];
    retainedIds?: string[];
    branch?: string;
    checkpointId?: string;
  }): boolean {
    const replay = this.context();
    const strict = Boolean(replay?.strict);
    const state = this.state;
    if (!saved.prefixIds.length || new Set(saved.prefixIds).size !== saved.prefixIds.length)
      return false;
    const prefixSet = new Set(saved.prefixIds);
    const retained = new Set((saved.retainedIds ?? []).map(hostIdentity));
    const sourceCache = new Map<string, Message[]>();
    const expandedSources = (baseId: string) => {
      let cached = sourceCache.get(baseId);
      if (!cached) {
        cached = sourceMessages(state, baseId);
        sourceCache.set(baseId, cached);
      }
      return cached;
    };
    const slotCache = new Map<string, string[][] | undefined>();
    const slotOptions = (baseId: string): string[][] | undefined => {
      if (slotCache.has(baseId)) return slotCache.get(baseId);
      const node = state.nodes[baseId];
      let result: string[][] | undefined;
      if (!node) result = undefined;
      else if (node.text === undefined)
        result = [node.messages!.filter((m) => m.role !== 'system').map((m) => m.id)];
      else {
        const options: string[][] = [];
        if (node.hostKey) options.push([node.hostKey]);
        const expanded = expandedSources(baseId)
          .filter((m) => m.role !== 'system')
          .map((m) => m.id);
        if (expanded.length) options.push(expanded);
        result = options.length ? options : [[]];
      }
      slotCache.set(baseId, result);
      return result;
    };
    const total = saved.prefixIds.length;
    const baseIds = state.base;
    const memo = new Map<string, string[] | null>();
    const matchFrom = (index: number, p: number): string[] | null => {
      if (p === total) {
        for (let j = index; j < baseIds.length; j++) {
          const options = slotOptions(baseIds[j]);
          if (!options) return null;
          if (options.some((tokens) => tokens.some((token) => prefixSet.has(token)))) return null;
        }
        return [];
      }
      if (index >= baseIds.length) return null;
      const memoKey = `${index}:${p}`;
      if (memo.has(memoKey)) return memo.get(memoKey)!;
      const options = slotOptions(baseIds[index]);
      if (!options) {
        memo.set(memoKey, null);
        return null;
      }
      for (const tokens of options) {
        if (!tokens.length) {
          const rest = matchFrom(index + 1, p);
          if (rest) {
            const out = [baseIds[index], ...rest];
            memo.set(memoKey, out);
            return out;
          }
          continue;
        }
        if (tokens.length > total - p) continue;
        let exact = true;
        for (let j = 0; j < tokens.length; j++) {
          if (tokens[j] !== saved.prefixIds[p + j]) {
            exact = false;
            break;
          }
        }
        if (!exact) continue;
        const rest = matchFrom(index + 1, p + tokens.length);
        if (rest) {
          const out = [baseIds[index], ...rest];
          memo.set(memoKey, out);
          return out;
        }
      }
      memo.set(memoKey, null);
      return null;
    };
    const bindingKey = strict && saved.branch
      ? hash([saved.checkpointId, saved.key, saved.branch, saved.summary, saved.prefixIds, saved.retainedIds])
      : undefined;
    const pending = this.nativeBinding;
    const rawSlots = pending && bindingKey === pending.key && saved.branch && replay?.scope?.branch.includes(saved.branch)
      ? baseIds.filter((id) => {
          const messages = state.nodes[id]?.messages;
          const message = messages?.[0];
          return messages?.length === 1 && message?.id === saved.key &&
            message.role === 'compactionSummary' && message.content === saved.summary;
        })
      : [];
    const recovered = rawSlots.length === 1 && pending?.sources.every(([id, fact]) => {
      const node = state.nodes[id];
      return node && factKey(node) === fact;
    }) ? pending.sources.map(([id]) => id) : undefined;
    const basePrefixIds = recovered ?? matchFrom(0, 0);
    if (!basePrefixIds?.length) return false;
    for (const id of basePrefixIds) {
      for (const source of expandedSources(id))
        if (retained.has(messageIdentity(source))) return false;
    }
    const boundary = strict
      ? (saved.branch ?? replay?.scope?.boundary ?? replay?.scope?.branch.at(-1))
      : undefined;
    if (
      strict &&
      replay?.scope &&
      boundary &&
      !replay.scope.branch.includes(boundary) &&
      boundary !== saved.branch
    )
      return false;
    const candidate = structuredClone(state);
    candidate.nextId = Math.max(candidate.nextId, this.storage.minNextId());
    const order = candidate.nextId++;
    const id = `x${String(order).padStart(6, '0')}`;
    candidate.nodes[id] = {
      id,
      text: saved.summary,
      sources: [...basePrefixIds],
      complete: true,
      hostKey: saved.key,
    };
    const edit: Edit = { sources: [...basePrefixIds], replacement: id, order };
    if (boundary) edit.branch = boundary;
    if (recovered) candidate.base = candidate.base.map((base) => base === rawSlots[0] ? id : base);
    candidate.edits.push(edit);
    const dedupeKey = saved.checkpointId ?? saved.key;
    candidate.nativeKeys = [...new Set([...(candidate.nativeKeys ?? []), ...this.storage.allNativeKeys(), dedupeKey])];
    if (strict) {
      candidate.strict = true;
      if (replay?.scope)
        candidate.scope = saved.branch && !replay.scope.branch.includes(saved.branch)
          ? { branch: [...replay.scope.branch, saved.branch], boundary: saved.branch }
          : { branch: [...replay.scope.branch], boundary: replay.scope.boundary };
    }
    try {
      this.commitAdopted(candidate, [candidate.nodes[id]]);
    } catch (error) {
      if (bindingKey) this.nativeBinding = {
        key: bindingKey, sources: basePrefixIds.map((base) => [base, factKey(state.nodes[base])]),
      };
      throw error;
    }
    this.nativeBinding = undefined;
    return true;
  }

  history(): string[] {
    return this.storage.versions();
  }

  versionOf(id: string): string | undefined {
    return this.storage.versionAtNode(id, true);
  }

  at(point: HistoryPoint): Node[] {
    if (point.commit && !this.storage.versions().includes(point.commit))
      throw new Error(`Unknown saved version: ${point.commit}`);
    const state = readPoint(this.state, this.storage, point, this.context());
    return structuredClone(
      currentIds(state).map((id) => ({ ...state.nodes[id], commit: state.commit })),
    );
  }

  fork(options: { session: string; directory: string; point: HistoryPoint }): void {
    if (options.point.commit && !this.storage.versions().includes(options.point.commit))
      throw new Error(`Cannot fork unadopted version: ${options.point.commit}`);
    const selected = retainedState(readPoint(this.state, this.storage, options.point));
    const retained = Object.values(selected.nodes).flatMap((node) => node.messages ?? []);
    const sharedEnvelopes = new Set(retained.map((message) => message.id));
    const retainedParts = new Set(retained.map(messageIdentity));
    const excludedParts = new Set(this.state.origin?.excludedParts ?? []);
    for (const node of Object.values(this.state.nodes))
      for (const message of node.messages ?? []) {
        if (
          sharedEnvelopes.has(message.id) &&
          message.calls?.length &&
          !retainedParts.has(messageIdentity(message))
        ) {
          excludedParts.add(messageIdentity(message));
        }
      }
    const child: State = {
      ...selected,
      session: options.session,
      origin: {
        directory: this.storage.directory,
        session: this.state.session,
        commit: selected.commit,
        through: options.point.through,
        excludedParts: [...excludedParts],
      },
    };
    const storage = new Storage(options.directory);
    storage.seed(child, this.storage);
  }

  /** Build a branch-restricted child state from the current host projection. */
  forkProjection(options: {
    session: string;
    messages: Message[];
    host: HostReplay;
    consumed?: ReadonlySet<string>;
  }): State {
    const state = this.state;
    const replay = options.host;
    const scope = replay.scope ? { branch: [...replay.scope.branch], boundary: replay.scope.boundary } : undefined;
    const candidateNodes: Record<string, Node> = {};
    const kept = new Set<string>();
    const addNode = (id: string): void => {
      if (kept.has(id)) return;
      const node = state.nodes[id] ?? candidateNodes[id];
      if (!node) return;
      kept.add(id);
      candidateNodes[id] = node;
      for (const source of node.sources) addNode(source);
    };
    const known = new Map<string, string>();
    const preference = [
      ...currentIds(state, { strict: true, scope }),
      ...state.base,
      ...Object.keys(state.nodes),
    ];
    for (const id of preference) {
      const node = state.nodes[id];
      if (!node?.messages) continue;
      const key = JSON.stringify(node.messages);
      if (!known.has(key)) known.set(key, id);
    }
    let nextId = Math.max(state.nextId, this.storage.minNextId());
    const base: string[] = [];
    for (const group of groupMessages(options.messages, options.consumed ?? new Set())) {
      if (group[0].replacement) {
        const existing = state.nodes[group[0].replacement];
        if (existing) {
          base.push(existing.id);
          addNode(existing.id);
        }
        continue;
      }
      const key = JSON.stringify(group);
      let id = known.get(key);
      if (!id) {
        id = `r${String(nextId++).padStart(6, '0')}`;
        candidateNodes[id] = {
          id,
          messages: structuredClone(group),
          sources: [],
          complete: isComplete(group),
        };
        kept.add(id);
      } else addNode(id);
      base.push(id);
    }
    const trial: State = {
      ...state,
      base: [...base],
      nodes: { ...state.nodes, ...candidateNodes },
      edits: state.edits,
      strict: true,
      scope,
    };
    const replayed = replayEdits(trial, replay);
    const edits = replayed.edits;
    for (const edit of edits) {
      for (const source of edit.sources) addNode(source);
      editOutputs(edit).forEach(addNode);
    }
    const finalNodes: Record<string, Node> = {};
    for (const id of Object.keys(state.nodes)) if (kept.has(id)) finalNodes[id] = state.nodes[id];
    for (const [id, node] of Object.entries(candidateNodes)) if (!finalNodes[id]) finalNodes[id] = node;
    const calls = new Set<string>();
    for (const node of Object.values(finalNodes))
      for (const message of node.messages ?? []) for (const call of message.calls ?? []) calls.add(call);
    const receipts = Object.fromEntries(
      Object.entries(state.receipts ?? {}).filter(([call]) => calls.has(call)),
    );
    const receiptMeta = Object.fromEntries(
      Object.entries(state.receiptMeta ?? {}).filter(([call]) => calls.has(call)),
    );
    const omittedCalls = state.omittedCalls?.filter((call) => calls.has(call));
    const {
      origin: _origin,
      nodes: _nodes,
      base: _base,
      edits: _edits,
      receipts: _receipts,
      receiptMeta: _receiptMeta,
      omittedCalls: _omittedCalls,
      scope: _scope,
      ...rest
    } = state;
    return {
      ...structuredClone(rest),
      session: options.session,
      base: [...base],
      edits: structuredClone(edits),
      nodes: structuredClone(finalNodes),
      nextId,
      strict: true,
      scope: structuredClone(scope),
      receipts: structuredClone(receipts),
      receiptMeta: structuredClone(receiptMeta),
      omittedCalls: omittedCalls ? [...omittedCalls] : undefined,
    };
  }
}
