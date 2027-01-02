import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import vm from 'node:vm';
import { session as tmpSession } from './session.ts';
import { createDshPlugin, observeUsage, publicMessage } from '../integrations/dsh.ts';
import { PenroLoop, sessionDirectory } from '../src/spi.ts';

type AnyObj = Record<string, any>;

/** Minimal faithful DSH v0.3 Session enforcing surfaceOp, sourceEventSeqs, and non-reentrant append. */
class FakeDshSession {
  readonly id: string;
  readonly header: { id: string; cwd: string; createdAt: number; version: number; isSeeded: boolean };
  readonly firstLiveSeq: number;
  readonly firstLifecycleSeq: number;
  readonly inheritedEventCount: number;
  batchAppends = 0;
  private readonly events: AnyObj[] = [];
  private surfaceNodes: number[] = [];
  private publishing = false;
  private reqContext: AnyObj | undefined;
  private readonly onAppend: (session: FakeDshSession, event: AnyObj) => void;

  constructor(
    id: string,
    cwd: string,
    onAppend: (session: FakeDshSession, event: AnyObj) => void,
    contextWindow = 128000,
    inheritedEventCount = 0,
  ) {
    this.id = id;
    this.header = { id, cwd, createdAt: Date.now(), version: 4, isSeeded: inheritedEventCount > 0 };
    this.inheritedEventCount = inheritedEventCount;
    this.firstLiveSeq = this.firstLifecycleSeq = inheritedEventCount;
    this.onAppend = onAppend;
    this.reqContext = { provider: 'mock', model: 'gpt-6-astra', contextWindow };
  }

  get surface() {
    return { nodes: [...this.surfaceNodes] };
  }

  requestContext() {
    return this.reqContext;
  }

  requestHeader() {
    return this.reqContext ? { config: { provider: this.reqContext.provider, model: this.reqContext.model } } : undefined;
  }

  get seq() {
    return this.events.length;
  }

  isOwnSeq(seq: number) {
    return seq >= this.inheritedEventCount && seq < this.events.length;
  }

  async readEvents(from = 0, to = this.events.length) {
    return this.events.slice(from, to);
  }

  snapshotEvents() {
    return [...this.events];
  }

  append(inputs: readonly (readonly [type: string, data: AnyObj, opts?: AnyObj])[]): readonly AnyObj[];
  append(type: string, data: AnyObj, opts?: AnyObj): AnyObj;
  append(type: string | readonly (readonly [string, AnyObj, AnyObj?])[], data?: AnyObj, opts?: AnyObj) {
    if (this.publishing) throw new Error('Reentrant session.append() is prohibited during publication');
    const single = typeof type === 'string';
    const inputs = typeof type === 'string' ? [[type, data!, opts] as const] : type;
    const order = [...this.surfaceNodes];
    const events = inputs.map(([type, data, opts], offset): AnyObj => {
      if (type === 'developer/message') {
        throw new Error('SessionFormatError: developer/message does not match an open turn and step');
      }
      const seq = this.events.length + offset;
      if (opts?.surfaceOp === 'append') {
        order.push(seq);
      } else if (opts?.surfaceOp?.op === 'replace') {
        const { startSeq, endSeq } = opts.surfaceOp;
        const sIdx = order.indexOf(startSeq);
        const eIdx = order.indexOf(endSeq);
        if (sIdx < 0 || eIdx < 0 || eIdx < sIdx) {
          throw new Error(`Invalid surfaceOp replace [${startSeq}..${endSeq}]`);
        }
        const shadowed = order.slice(sIdx, eIdx + 1);
        const sources: number[] = opts.sourceEventSeqs ?? [];
        for (const s of shadowed) {
          if (!sources.includes(s)) throw new Error(`sourceEventSeqs missing shadowed seq ${s}`);
        }
        order.splice(sIdx, shadowed.length, seq);
      }
      return { seq, time: Date.now(), type, data, ...(opts ?? {}) };
    });
    this.events.push(...events);
    this.surfaceNodes = order;
    if (!single) this.batchAppends++;
    this.publishing = true;
    try {
      for (const event of events) this.onAppend(this, event);
    } finally {
      this.publishing = false;
    }
    return single ? events[0] : events;
  }

  deriveMessages(): AnyObj[] {
    const out: AnyObj[] = [];
    for (const seq of this.surfaceNodes) {
      const ev = this.events[seq];
      if (!ev) continue;
      if (ev.type === 'user/message') {
        out.push(ev.data);
      } else if (ev.type === 'system/message' || ev.type === 'developer/message' || ev.type === 'assistant/message') {
        if (ev.data.message.content.length > 0) out.push(ev.data.message);
      } else if (ev.type === 'tool/result') {
        out.push(ev.data.message);
      }
    }
    return out;
  }

  get rawEventCount() {
    return this.events.length;
  }
}

function createFakeCordis() {
  const listeners = new Map<string, Array<(...args: any[]) => any>>();
  const sections: AnyObj[] = [];
  const tools = new Map<string, AnyObj>();
  const commands = new Map<string, AnyObj>();
  const routes = new Map<string, AnyObj>();
  const disposers: Array<() => void> = [];
  const live = new Map<string, FakeDshSession>();
  const stored = new Map<string, { header: FakeDshSession['header']; events: AnyObj[] }>();
  const steps = new WeakMap<AnyObj, { turn: number; step: number; signal: AbortSignal; toolStep: object }>();

  function persist(session: FakeDshSession) {
    stored.set(session.id, structuredClone({ header: session.header, events: session.snapshotEvents() }));
  }

  function attach(session: FakeDshSession) {
    live.set(session.id, session);
    persist(session);
    return session;
  }

  function createSession(id: string, cwd: string, contextWindow = 128000, inheritedEventCount = 0) {
    return attach(new FakeDshSession(id, cwd, (s, ev) => emitSync('session/event', s, ev), contextWindow, inheritedEventCount));
  }

  const backend = {
    async stat(id: string) {
      const saved = stored.get(id);
      if (saved) return { header: { ...saved.header, delegationDepth: 0 }, eventCount: saved.events.length };
    },
    async open(id: string, mode: string) {
      assert.equal(mode, 'read');
      const saved = stored.get(id);
      assert.ok(saved);
      return {
        async read(offset: number, length: number) {
          return { events: structuredClone(saved.events.slice(offset, offset + length)) };
        },
        async close() {},
      };
    },
  };

  const ctx: AnyObj = {
    on(event: string, fn: (...args: any[]) => any) {
      const list = listeners.get(event) ?? [];
      list.push(fn);
      listeners.set(event, list);
      disposers.push(() => {
        const cur = listeners.get(event);
        if (!cur) return;
        const idx = cur.indexOf(fn);
        if (idx >= 0) cur.splice(idx, 1);
      });
    },
    inject(_deps: string[], fn: (c: AnyObj) => void) {
      fn(ctx);
    },
    effect(fn: () => (() => void) | void) {
      const dispose = fn();
      if (typeof dispose === 'function') disposers.push(dispose);
    },
    disposeAll() {
      while (disposers.length) disposers.pop()!();
    },
    sessions: {
      get(id: string) { return live.get(id); },
      async flush(session: FakeDshSession) {
        if (live.get(session.id) !== session) return false;
        persist(session);
        return true;
      },
    },
    get(name: string) { return name === 'sessionPersistence' ? backend : undefined; },
    systemPrompt: {
      section(def: AnyObj) {
        sections.push(def);
        return () => {};
      },
    },
    tools: {
      register(def: AnyObj) {
        tools.set(def.name, def);
        return () => tools.delete(def.name);
      },
    },
    commands: {
      register(def: AnyObj) {
        commands.set(def.name, def);
        return () => commands.delete(def.name);
      },
    },
    webServer: {
      register(def: AnyObj) {
        if (routes.has(def.path)) {
          throw new Error(`webserver: duplicate exact route "${def.path}"`);
        }
        routes.set(def.path, def);
        return () => routes.delete(def.path);
      },
    },
  };

  async function emit(event: string, ...args: any[]) {
    for (const fn of listeners.get(event) ?? []) await fn(...args);
  }

  function emitSync(event: string, ...args: any[]) {
    for (const fn of listeners.get(event) ?? []) fn(...args);
  }

  function waterfall(event: string, args: unknown[], terminal: AnyObj) {
    const list = listeners.get(event) ?? [];
    let idx = 0;
    const next = async (): Promise<AnyObj> => idx < list.length ? list[idx++](...args, next) : terminal;
    return next();
  }

  async function runPreStep(agent: AnyObj, messages: AnyObj[], turn = 1, step = 1) {
    const session = agent.session as FakeDshSession;
    const previous = steps.get(agent);
    if (previous) {
      session.append('step/end', { turn: previous.turn, step: previous.step });
      steps.delete(agent);
    }
    if (previous?.turn !== turn) {
      if (previous) session.append('turn/end', { turn: previous.turn, reason: { kind: 'completed' } });
      session.append('turn/start', { turn });
    }
    const signal = previous?.turn === turn ? previous.signal : new AbortController().signal;
    const payload = { agent, turn, step, signal };
    const modelSelection = { provider: 'mock', model: 'gpt-6-astra' };
    const decision = await waterfall('agent/pre-step', [{ ...payload, messages, modelSelection }], { kind: 'enter', messages });
    if (decision.kind === 'enter') {
      steps.set(agent, { turn, step, signal, toolStep: { agent } });
      session.append('step/start', { turn, step });
      await waterfall('agent/request', [payload], modelSelection);
      for (const msg of decision.messages) session.append('user/message', msg, { surfaceOp: 'append' });
    }
    return decision;
  }

  function execution(agent: AnyObj, call: AnyObj) {
    const phase = steps.get(agent);
    const { callId, name, arguments: args, turn, step } = call.data;
    assert.ok(phase && phase.turn === turn && phase.step === step);
    return { agent, name, callId, rootCallId: callId, arguments: JSON.parse(args),
      signal: phase.signal, toolStep: phase.toolStep, definition: tools.get(name) ?? { name, host: 'independent' } };
  }

  function runPostExecute(agent: AnyObj, call: AnyObj, result: AnyObj) {
    return waterfall('tools/post-execute', [execution(agent, call), result], { kind: 'accept' });
  }

  return { ctx, sections, tools, commands, routes, emit, attach, createSession, runPreStep, execution, runPostExecute };
}

function userMsg(text: string): AnyObj {
  return { id: randomUUID(), role: 'user', content: [{ type: 'text', text }], source: { kind: 'user' } };
}

function assistantMsg(content: AnyObj[]): AnyObj {
  return { id: randomUUID(), role: 'assistant', content, source: { kind: 'model', provider: 'mock', model: 'gpt-6-astra' } };
}

function recordToolCall(session: FakeDshSession, turn: number, step: number, callId: string, name: string, args: AnyObj) {
  return session.append('tool/call', { turn, step, callId, name, arguments: JSON.stringify(args) });
}

function startTool(session: FakeDshSession, turn: number, step: number, callId: string, name: string, args: AnyObj) {
  const message = assistantMsg([{ type: 'tool-call', id: callId, name, arguments: JSON.stringify(args) }]);
  session.append('assistant/message', { turn, step, message }, { surfaceOp: 'append' });
  return recordToolCall(session, turn, step, callId, name, args);
}

function finishTool(session: FakeDshSession, call: AnyObj, output: string | AnyObj[], isError = false) {
  const { turn, step, callId } = call.data;
  const message = toolResultMsg(callId, typeof output === 'string' ? output : '', isError);
  if (typeof output !== 'string') message.content = output;
  return session.append('tool/result', { turn, step, message }, { surfaceOp: 'append', sourceEventSeqs: [call.seq] });
}

function compactCheckpoint(session: FakeDshSession, compactionId: string, startSeq: number, endSeq: number, text: string) {
  const order = session.surface.nodes;
  const shadowedSeqs = order.slice(order.indexOf(startSeq), order.indexOf(endSeq) + 1);
  const content = [{ type: 'text', text }];
  return session.append([
    ['compaction/start', { compactionId, turn: null }],
    ['compaction/summary', { compactionId, summary: content, shadowedRange: { start: startSeq, end: endSeq }, shadowedSeqs, retainedSeqs: [] }],
    ['user/message', { id: randomUUID(), role: 'user', content, source: { kind: 'compact-checkpoint', compactionId } }, {
      surfaceOp: { op: 'replace', startSeq, endSeq }, sourceEventSeqs: [session.seq, session.seq + 1, ...shadowedSeqs],
    }],
  ])[2];
}

function toolResultMsg(toolCallId: string, text: string, isError = false): AnyObj {
  return {
    id: randomUUID(),
    role: 'tool',
    toolCallId,
    isError,
    content: [{ type: 'text', text }],
    source: { kind: 'tool', callId: toolCallId },
  };
}

test('DSH lifecycle: surfaceOp replacement, deletion, usage accounting, and uninstall survival', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, sections, tools, emit, createSession, execution, runPreStep } = createFakeCordis();
  let capturedCore: PenroLoop | undefined;
  const plugin = createDshPlugin({
    dshHome: directory,
    onCore: (core) => {
      capturedCore = core;
    },
  });
  plugin.apply(ctx);

  const session = createSession('dsh-sess-1', workspace);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  await emit('agent/created', { agent, source: 'startup' });
  assert.ok(capturedCore, 'core should be created on agent/created');

  // Seed system message + two completed turns
  session.append(
    'system/message',
    { turn: 0, step: 0, message: { id: randomUUID(), role: 'system', content: [{ type: 'text', text: 'You are DSH.' }], source: { kind: 'system-prompt' } } },
    { surfaceOp: 'append' },
  );
  await runPreStep(agent, [userMsg('Investigate the parser bug.')], 1, 1);
  session.append(
    'assistant/message',
    {
      turn: 1,
      step: 1,
      message: assistantMsg([{ type: 'tool-call', id: 'c1', name: 'bash', arguments: '{"command":"cat log.txt"}' }]),
      usage: { inputTokens: 1000, cacheReadTokens: 9000, cacheWriteTokens: 500, outputTokens: 200 },
    },
    { surfaceOp: 'append' },
  );
  // Verify disjoint DSH TokenUsage maps to total input (1000 + 9000 + 500 = 10500, cached = 9000)
  assert.equal(capturedCore!.status().input, 10500);
  assert.equal(capturedCore!.status().lastCached, 9000);

  finishTool(session, recordToolCall(session, 1, 1, 'c1', 'bash', { command: 'cat log.txt' }), 'Parser fails on empty CSV row 42.');
  await runPreStep(agent, [], 1, 2);
  session.append(
    'assistant/message',
    { turn: 1, step: 2, message: assistantMsg([{ type: 'text', text: 'Found root cause on row 42.' }]) },
    { surfaceOp: 'append' },
  );
  await runPreStep(agent, [userMsg('Now fix it and add a test.')], 2, 1);

  // Check system prompt section includes Penro archive path
  const promptText = sections[0].text({ session });
  assert.match(promptText, /penro_context/);
  assert.match(promptText, /history\.txt/);

  // Model calls penro_context find
  const penroTool = tools.get('penro_context')!;
  assert.ok(penroTool);
  assert.equal(penroTool.isConcurrencySafe(), false);
  const findArgs = { action: 'find', queries: ['row 42'] };
  const findCall = startTool(session, 2, 1, 'pc_find', 'penro_context', findArgs);
  const findOut = await penroTool.execute(findArgs, execution(agent, findCall));
  assert.equal(findOut.status, 'context_lookup');
  assert.match(findOut.text, /r00000/);
  finishTool(session, findCall, findOut.text);
  await runPreStep(agent, [], 2, 2);

  // Model calls penro_context replace (folding Turn 1 and deleting the completed find call; self-call is auto-consumed into the receipt)
  // Also place a stale Penro compaction notice right before the replace call to verify it gets absorbed!
  session.append(
    'user/message',
    {
      id: randomUUID(),
      role: 'user',
      content: [{ type: 'text', text: 'STALE_NOTICE_BEFORE_REPLACE' }],
      source: { kind: 'penro-loop', form: 'notice', summary: 'Penro Loop compaction notice' },
    },
    { surfaceOp: 'append' },
  );
  const nodesBefore = capturedCore!.view();
  const firstId = nodesBefore[0].id;
  const secondId = nodesBefore[1].id;
  const findGroupId = nodesBefore.at(-1)!.id;
  const replaceCallId = 'pc_replace';
  const replaceChanges = [
    { start_id: firstId, end_id: secondId, text: 'Root cause identified: parser fails on empty CSV row 42.' },
    { start_id: findGroupId, text: null },
  ];
  const replaceArgs = { action: 'replace', changes: replaceChanges };
  const replaceCall = startTool(session, 2, 2, replaceCallId, 'penro_context', replaceArgs);
  const replaceOut = await penroTool.execute(replaceArgs, execution(agent, replaceCall));
  assert.equal(replaceOut.status, 'prepared');
  assert.equal(capturedCore!.status().local_compaction_count, 0);
  const result = finishTool(session, replaceCall, replaceOut.text);
  assert.equal(session.batchAppends, 0);

  await runPreStep(agent, [], 2, 3);
  assert.equal(session.batchAppends, 1);
  assert.equal(capturedCore!.status().local_compaction_count, 1);
  assert.equal(session.snapshotEvents()[result.seq], result);
  const derived = session.deriveMessages();

  // System prompt preserved at index 0, summary replaced [firstId..secondId], deletion replaced with compact tombstone, receipt replaced self-call at tail
  assert.equal(derived[0].role, 'system');
  assert.ok(derived.some((m) => m.role === 'user' && /<penro_summary/.test(m.content[0]?.text ?? '')));
  assert.equal(derived.filter((m) => m.role === 'user' && /<penro_receipt>/.test(m.content[0]?.text ?? '')).length, 1);
  // Self-consumed penro_context call, tool/result, and preceding stale notice must be shadowed off the live surface
  assert.ok(!derived.some((m) => m.role === 'tool' && m.toolCallId === replaceCallId));
  assert.ok(!derived.some((m) => m.role === 'assistant' && m.content.some((b: AnyObj) => b.id === replaceCallId)));
  assert.ok(!derived.some((m) => /STALE_NOTICE_BEFORE_REPLACE/.test(m.content[0]?.text ?? '')));
  // Original raw log remains append-only and intact
  assert.ok(session.rawEventCount > derived.length);
  // Plain-file archive on disk retains original evidence
  const archiveText = readFileSync(join(capturedCore!.archive, 'history.txt'), 'utf8');
  assert.match(archiveText, /empty CSV row 42/);

  // Simulate uninstalling Penro Loop: existing DSH surface keeps summaries intact and new turns continue natively
  await emit('agent/disposed', { agent });
  session.append('user/message', userMsg('Continuing natively after uninstall.'), { surfaceOp: 'append' });
  const afterUninstall = session.deriveMessages();
  assert.equal(afterUninstall.length, derived.length + 1);
  assert.ok(afterUninstall.some((m) => /<penro_summary/.test(m.content[0]?.text ?? '')));
  assert.equal(afterUninstall.at(-1)!.content[0].text, 'Continuing natively after uninstall.');
});

test('DSH /penro freeze keeps existing summaries, suppresses notices/offloads/replaces, and persists across reload', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, sections, tools, commands, emit, createSession, execution, runPreStep, runPostExecute } = createFakeCordis();
  let capturedCore: PenroLoop | undefined;
  const plugin = createDshPlugin({ dshHome: directory, usableWindow: 4000, onCore: (core) => { capturedCore = core; } });
  plugin.apply(ctx);

  const session = createSession('dsh-freeze-1', workspace, 8000);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  await emit('agent/created', { agent, source: 'startup' });

  const penroCmd = commands.get('penro')!;
  assert.ok(penroCmd);
  const statusBefore = await penroCmd.handler({ agent, rawInput: 'status' });
  assert.equal(statusBefore.kind, 'success');
  assert.match(statusBefore.text, /\(active\)/);

  const presetRes = await penroCmd.handler({ agent, rawInput: 'preset paper-v1' });
  assert.equal(presetRes.kind, 'success');
  assert.match(presetRes.text, /paper-v1/);

  // Freeze session
  const freezeRes = await penroCmd.handler({ agent, rawInput: 'freeze' });
  assert.equal(freezeRes.kind, 'success');
  assert.equal(sections[0].text({ session }), '');

  // Pre-step passes new messages through untouched without injecting any Penro notice
  session.append('user/message', userMsg('Big prior context ' + 'x'.repeat(12000)), { surfaceOp: 'append' });
  session.append(
    'assistant/message',
    {
      turn: 1,
      step: 1,
      message: assistantMsg([{ type: 'text', text: 'done' }]),
      usage: { inputTokens: 3900, outputTokens: 100 },
    },
    { surfaceOp: 'append' },
  );
  const decision = await runPreStep(agent, [userMsg('Next turn while frozen')], 2, 1);
  assert.equal(decision.messages.length, 1);
  assert.equal(decision.messages[0].content[0].text, 'Next turn while frozen');

  // Tool post-execute skips offloading while frozen
  const hugeOut = 'line\n'.repeat(4000);
  const bashArgs = { command: 'cat big.log' };
  const frozenCall = startTool(session, 2, 1, 'bash-frozen', 'bash', bashArgs);
  const postFrozen = await runPostExecute(agent, frozenCall, { isError: false, content: [{ type: 'text', text: hugeOut }] });
  assert.equal(postFrozen.content, undefined);
  finishTool(session, frozenCall, hugeOut);

  await runPreStep(agent, [], 2, 2);
  const penroTool = tools.get('penro_context')!;
  const frozenArgs = { action: 'replace', changes: [{ start_id: 'r000001', end_id: '@end', text: 'x' }] };
  const replaceFrozen = startTool(session, 2, 2, 'c2', 'penro_context', frozenArgs);
  await assert.rejects(() => penroTool.execute(frozenArgs, execution(agent, replaceFrozen)), /frozen/i);
  finishTool(session, replaceFrozen, 'Penro Loop is frozen', true);

  // Unfreeze and verify post-execute skips already-spilled DSH output but offloads raw huge bash output
  const unfreezeRes = await penroCmd.handler({ agent, rawInput: 'unfreeze' });
  assert.equal(unfreezeRes.kind, 'success');
  await runPreStep(agent, [], 2, 3);
  const spilled = startTool(session, 2, 3, 'bash-spilled', 'bash', bashArgs);
  const hostSpill = hugeOut + '\nFull output saved to: /tmp/spill.txt';
  const skippedSpill = await runPostExecute(agent, spilled, { isError: false, content: [{ type: 'text', text: hostSpill }] });
  assert.equal(skippedSpill.content, undefined);
  finishTool(session, spilled, hostSpill);

  await runPreStep(agent, [], 2, 4);
  const offloadCall = startTool(session, 2, 4, 'bash-offload', 'bash', bashArgs);
  const image = { type: 'image', data: 'eA==', mimeType: 'image/png' };
  const offloaded = await runPostExecute(agent, offloadCall, { isError: false, content: [{ type: 'text', text: hugeOut }, image] });
  assert.ok(offloaded.content?.[0]?.text, 'large bash output should be offloaded once unfrozen');
  assert.ok(offloaded.content[0].text.length < hugeOut.length);
  assert.deepEqual(offloaded.content.slice(1), [image]);
  assert.equal(capturedCore!.status().bash_ingress_offload_count, 0);
  finishTool(session, offloadCall, offloaded.content);
  assert.equal(capturedCore!.status().bash_ingress_offload_count, 1);
});

test('DSH native compaction checkpoint and publicMessage translation', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, emit, createSession, runPreStep, routes } = createFakeCordis();
  const session = createSession('dsh-native-1', workspace);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  const legacyDir = sessionDirectory(directory, session.id);
  const legacy = new PenroLoop({ workspace, directory: legacyDir, session: session.id });

  const u1 = session.append('user/message', userMsg('Early prompt'), { surfaceOp: 'append' });
  const a1 = session.append(
    'assistant/message',
    { turn: 1, step: 1, message: assistantMsg([{ type: 'reasoning', text: 'hmm' }, { type: 'text', text: 'Early answer' }]) },
    { surfaceOp: 'append' },
  );
  const translated = publicMessage(a1.data.message, legacy);
  assert.ok(Array.isArray(translated.content));
  assert.equal((translated.content as AnyObj[])[0].type, 'thinking');

  const summary = 'Native compaction summary';
  const compactionId = 'cmp_legacy';
  legacy.sync(session.deriveMessages().map((m) => publicMessage(m, legacy)));
  legacy.nativeCompacted({ key: compactionId, summary, prefixIds: [u1.data.id, a1.data.message.id] });
  const legacyReplacement = legacy.replacementFor(compactionId);
  assert.ok(legacyReplacement);
  writeFileSync(join(legacyDir, 'dsh-state.json'), JSON.stringify({ frozen: false, telemetry: { nativeCompactions: 1 } }));
  const checkpoint = compactCheckpoint(session, compactionId, u1.seq, a1.seq, summary);
  await ctx.sessions.flush(session);

  let capturedCore: PenroLoop | undefined;
  createDshPlugin({ dshHome: directory, onCore: (c) => { capturedCore = c; } }).apply(ctx);
  await emit('agent/created', { agent, source: 'resume' });
  const route = routes.get('/api/penro-loop/status')!;
  const url = '/api/penro-loop/status?sessionId=' + session.id;
  assert.ok(capturedCore!.view().some((node) => node.id === legacyReplacement));
  assert.equal(capturedCore!.status().native_compaction_count, 0);
  assert.equal((await callRoute(route, 'GET', url)).json.status.native_compaction_count, 1);

  compactCheckpoint(session, 'cmp_new', checkpoint.seq, checkpoint.seq, summary);
  await runPreStep(agent, [userMsg('Post-compaction prompt')], 2, 1);
  assert.equal(capturedCore!.status().native_compaction_count, 1);
  assert.equal((await callRoute(route, 'GET', url)).json.status.native_compaction_count, 2);
  await runPreStep(agent, [], 2, 2);
  assert.equal((await callRoute(route, 'GET', url)).json.status.native_compaction_count, 2);

  // observeUsage ignores malformed/negative payloads safely and normalizes missing cacheReadTokens to 0
  assert.equal(observeUsage(capturedCore!, undefined), false);
  assert.equal(observeUsage(capturedCore!, { inputTokens: -1, outputTokens: 10 }), false);
  assert.equal(observeUsage(capturedCore!, { inputTokens: 100, cacheReadTokens: 900, outputTokens: 10 }), true);
  assert.equal(observeUsage(capturedCore!, { inputTokens: 9000, outputTokens: 10 }), true);
  assert.equal(capturedCore!.status().cacheHitRate, 900 / 10000);
});

test('DSH protected host bootstrap anchors stay untouched on surface replacement and skip host-truncated reads', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, tools, emit, createSession, execution, runPreStep, runPostExecute } = createFakeCordis();
  let capturedCore: PenroLoop | undefined;
  createDshPlugin({ dshHome: directory, onCore: (c) => { capturedCore = c; } }).apply(ctx);

  const session = createSession('dsh-anchors-1', workspace);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  await emit('agent/created', { agent, source: 'startup' });

  session.append(
    'system/message',
    { turn: 0, step: 0, message: { id: randomUUID(), role: 'system', content: [{ type: 'text', text: 'DSH system' }], source: { kind: 'system-prompt' } } },
    { surfaceOp: 'append' },
  );
  // Turn 1 user prompt followed immediately by DSH bootstrap anchors (AGENTS.md, runtime-context, skill-catalog)
  const u1 = session.append('user/message', userMsg('Inspect service.log'), { surfaceOp: 'append' });
  const aInst = session.append(
    'user/message',
    { id: randomUUID(), role: 'user', content: [{ type: 'text', text: '<system-reminder>AGENTS.md</system-reminder>' }], source: { kind: 'agent-instructions', form: 'instructions' } },
    { surfaceOp: 'append' },
  );
  const rCtx = session.append(
    'user/message',
    { id: randomUUID(), role: 'user', content: [{ type: 'text', text: '<system-reminder>runtime</system-reminder>' }], source: { kind: 'runtime-context', form: 'snapshot', sections: [] } },
    { surfaceOp: 'append' },
  );
  const sCat = session.append(
    'user/message',
    { id: randomUUID(), role: 'user', content: [{ type: 'text', text: '<system-reminder>skills</system-reminder>' }], source: { kind: 'skill-catalog', form: 'catalog' } },
    { surfaceOp: 'append' },
  );
  session.append(
    'assistant/message',
    { turn: 1, step: 1, message: assistantMsg([{ type: 'tool-call', id: 'b1', name: 'bash', arguments: '{"command":"cat service.log"}' }]) },
    { surfaceOp: 'append' },
  );
  finishTool(session, recordToolCall(session, 1, 1, 'b1', 'bash', { command: 'cat service.log' }), 'ERROR SKU-7741');
  session.append(
    'assistant/message',
    { turn: 1, step: 2, message: assistantMsg([{ type: 'text', text: 'Found SKU-7741.' }]) },
    { surfaceOp: 'append' },
  );
  await runPreStep(agent, [userMsg('Now condense Turn 1.')], 2, 1);

  // Protected host anchors must NOT appear as PenroLoop groups
  const penroTool = tools.get('penro_context')!;
  const before = capturedCore!.view();
  assert.ok(!before.some((n) => JSON.stringify(n.messages ?? '').includes('AGENTS.md')));
  assert.ok(!before.some((n) => JSON.stringify(n.messages ?? '').includes('skills')));

  const callId = 'pc_rep_anchor';
  const replaceChanges = [{ start_id: before[0].id, end_id: before[2].id, text: 'Turn 1: found SKU-7741.' }];
  const args = { action: 'replace', changes: replaceChanges };
  const call = startTool(session, 2, 1, callId, 'penro_context', args);
  const res = await penroTool.execute(args, execution(agent, call));
  finishTool(session, call, res.text);

  const observed: number[][] = [];
  ctx.on('session/event', (s: FakeDshSession, ev: AnyObj) => {
    if (s === session && ev.data?.source?.kind === 'penro-loop' && ev.surfaceOp?.op === 'replace') observed.push(s.surface.nodes);
  });
  await runPreStep(agent, [], 2, 2);
  assert.equal(session.batchAppends, 1);

  const surface = session.surface.nodes;
  const anchors = [aInst.seq, rCtx.seq, sCat.seq];
  assert.deepEqual(surface.filter((seq) => anchors.includes(seq)), anchors);
  assert.ok(!surface.includes(u1.seq));
  assert.ok(observed.length >= 3, 'replacement spans must not cross the bootstrap anchors');
  for (const order of observed) assert.deepEqual(order, surface);
  assert.ok(session.deriveMessages().some((m) => /<penro_summary/.test(m.content[0]?.text ?? '')));

  await runPreStep(agent, [userMsg('Follow up')], 3, 1);
  const after = capturedCore!.view();
  assert.ok(!after.some((n) => n.id === before[0].id));
  assert.ok(after.some((n) => n.text?.includes('Turn 1: found SKU-7741.')));

  // Host-truncated read/bash outputs with <path> or omitted-lines hints are skipped by Penro offload
  const hugeHostTruncated = '<path>/tmp/service.log</path>\n' + 'x'.repeat(25000) + '\n[read this file directly for omitted lines.]';
  const readCall = startTool(session, 3, 1, 'host-truncated', 'read', { file_path: 'service.log' });
  const post = await runPostExecute(agent, readCall, { isError: false, content: [{ type: 'text', text: hugeHostTruncated }] });
  assert.equal(post.content, undefined);
  finishTool(session, readCall, hugeHostTruncated);
});

async function callRoute(route: AnyObj, method: string, url: string, body?: unknown, peer?: AnyObj) {
  const headers: Record<string, string> = {};
  let statusCode = 200;
  let rawBody = '';
  const res = {
    set statusCode(code: number) {
      statusCode = code;
    },
    get statusCode() {
      return statusCode;
    },
    setHeader(k: string, v: string) {
      headers[k.toLowerCase()] = v;
    },
    end(data = '') {
      rawBody = String(data);
    },
  };
  const payload = body === undefined ? [] : [Buffer.from(typeof body === 'string' ? body : JSON.stringify(body))];
  const req = {
    method,
    url,
    async *[Symbol.asyncIterator]() {
      for (const chunk of payload) yield chunk;
    },
  };
  await route.handler(req, res, peer);
  return { statusCode, headers, json: JSON.parse(rawBody) };
}

test('DSH Web UI routes serve status snapshots, hydrate historical usage, handle freeze/preset actions, and client bundle registers composer.dock pill', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, routes, emit, createSession } = createFakeCordis();
  createDshPlugin({ dshHome: directory, usableWindow: 4000 }).apply(ctx);

  const statusRoute = routes.get('/api/penro-loop/status');
  const actionRoute = routes.get('/api/penro-loop/action');
  assert.ok(statusRoute, 'status route should register on webServer');
  assert.ok(actionRoute, 'action route should register on webServer');

  // Missing sessionId returns 400
  const bad = await callRoute(statusRoute, 'GET', '/api/penro-loop/status');
  assert.equal(bad.statusCode, 400);

  // Ready snapshot before session starts
  const ready = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=dsh-web-1');
  assert.equal(ready.statusCode, 200);
  assert.equal(ready.json.ready, true);
  assert.equal(ready.json.preset, 'latest');
  assert.equal(ready.json.frozen, false);

  // Active session with usage updates live snapshot
  const session = createSession('dsh-web-1', workspace, 128000);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  await emit('agent/created', { agent, source: 'startup' });
  session.append(
    'assistant/message',
    {
      turn: 1,
      step: 1,
      message: assistantMsg([{ type: 'text', text: 'hello' }]),
      usage: { inputTokens: 1200, cacheReadTokens: 8800, cacheWriteTokens: 0, outputTokens: 200 },
    },
    { surfaceOp: 'append' },
  );

  const live = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=dsh-web-1');
  assert.equal(live.statusCode, 200);
  assert.equal(live.json.ready, false);
  assert.equal(live.json.status.input, 10000);
  assert.equal(live.json.status.requests, 1);

  // One-click preset switch and freeze/unfreeze via POST /api/penro-loop/action
  const switched = await callRoute(actionRoute, 'POST', '/api/penro-loop/action', {
    sessionId: 'dsh-web-1',
    action: 'preset',
    preset: 'paper-v1',
  });
  assert.equal(switched.statusCode, 200);
  assert.equal(switched.json.preset, 'paper-v1');

  const frozen = await callRoute(actionRoute, 'POST', '/api/penro-loop/action', {
    sessionId: 'dsh-web-1',
    action: 'freeze',
  });
  assert.equal(frozen.statusCode, 200);
  assert.equal(frozen.json.frozen, true);

  const resumed = await callRoute(actionRoute, 'POST', '/api/penro-loop/action', {
    sessionId: 'dsh-web-1',
    action: 'unfreeze',
  });
  assert.equal(resumed.statusCode, 200);
  assert.equal(resumed.json.frozen, false);

  const unsupported = await callRoute(actionRoute, 'POST', '/api/penro-loop/action', {
    sessionId: 'dsh-web-1',
    action: 'noop',
  });
  assert.equal(unsupported.statusCode, 400);

  // Load integrations/dsh-client.js in a minimal browser ModuleLoader sandbox
  const bundleSrc = readFileSync(new URL('../integrations/dsh-client.js', import.meta.url), 'utf8');
  let registeredDef: AnyObj | undefined;
  const sandbox = {
    window: {
      __ModuleLoader__: {
        load(def: AnyObj) {
          registeredDef = def;
        },
      },
    },
  };
  vm.runInNewContext(bundleSrc, sandbox);
  assert.equal(registeredDef?.id, 'penro-loop');
  assert.equal(typeof registeredDef?.factory, 'function');

  const fakeReact = {
    createElement: (...args: unknown[]) => args,
    useState: (v: unknown) => [v, () => {}],
    useEffect: () => {},
    useCallback: (fn: unknown) => fn,
    useRef: (v: unknown) => ({ current: v }),
  };
  const mod = registeredDef!.factory((id: string) => {
    if (id === 'react') return fakeReact;
    if (id === 'react-dom') return { createPortal: (node: unknown) => node };
    throw new Error(`Unexpected require: ${id}`);
  });
  assert.equal(mod.name, 'penro-loop-ui');
  assert.deepEqual(Array.from(mod.inject), ['slots']);

  const slotRegistrations: AnyObj[] = [];
  mod.apply({
    slots: {
      inject(slotName: string, fn: () => unknown) {
        assert.equal(slotName, 'conversation.composer.dock');
        return fn();
      },
      register(meta: AnyObj, component: unknown) {
        slotRegistrations.push({ meta, component });
        return () => {};
      },
    },
  });
  assert.equal(slotRegistrations.length, 1);
  assert.equal(slotRegistrations[0].meta.name, 'conversation.composer.dock');
  assert.equal(slotRegistrations[0].meta.id, 'penro-loop-status');
  assert.equal(typeof slotRegistrations[0].component, 'function');

  // Re-attaching a fresh plugin instance to an existing persisted session hydrates historical usage and persisted preset
  const fresh = createFakeCordis();
  fresh.attach(session);
  createDshPlugin({ dshHome: directory, usableWindow: 4000 }).apply(fresh.ctx);
  const rehydrated = await callRoute(fresh.routes.get('/api/penro-loop/status')!, 'GET', '/api/penro-loop/status?sessionId=dsh-web-1');
  assert.equal(rehydrated.statusCode, 200);
  assert.equal(rehydrated.json.status.input, 10000);
  assert.equal(rehydrated.json.status.requests, 1);
  assert.equal(rehydrated.json.preset, 'paper-v1');
});

test('DSH surface-order parallel tool pruning, host reminders, mid-surface system protection, and fork resilience', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, tools, emit, createSession, execution, runPreStep, runPostExecute } = createFakeCordis();
  let capturedCore: PenroLoop | undefined;
  createDshPlugin({ dshHome: directory, onCore: (c) => { capturedCore = c; } }).apply(ctx);

  const session = createSession('dsh-integrity-1', workspace);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  await emit('agent/created', { agent, source: 'startup' });

  // Parallel tool call A+B where DSH native pruner rewrites result A to a higher seq while keeping surface position before B
  session.append('user/message', userMsg('Inspect both files'), { surfaceOp: 'append' });
  session.append(
    'assistant/message',
    {
      turn: 1,
      step: 1,
      message: assistantMsg([
        { type: 'tool-call', id: 'call_a', name: 'bash', arguments: '{"command":"cat a.txt"}' },
        { type: 'tool-call', id: 'call_b', name: 'bash', arguments: '{"command":"cat b.txt"}' },
      ]),
    },
    { surfaceOp: 'append' },
  );
  const callA = recordToolCall(session, 1, 1, 'call_a', 'bash', { command: 'cat a.txt' });
  const callB = recordToolCall(session, 1, 1, 'call_b', 'bash', { command: 'cat b.txt' });
  const resA = finishTool(session, callA, 'raw A output');
  finishTool(session, callB, 'raw B output');
  // Native tool-result pruner replaces resA in-place with a newer seq > resB.seq
  session.append(
    'tool/result',
    { turn: 1, step: 1, message: toolResultMsg('call_a', '[pruned A]') },
    { surfaceOp: { op: 'replace', startSeq: resA.seq, endSeq: resA.seq }, sourceEventSeqs: [resA.seq] },
  );
  // Mid-conversation system update + latest genuine human request + DSH repeat-tool-reminder
  const midSys = session.append(
    'system/message',
    { turn: 2, step: 0, message: { id: randomUUID(), role: 'system', content: [{ type: 'text', text: 'Updated host system rule' }], source: { kind: 'system-prompt' } } },
    { surfaceOp: 'append' },
  );
  await runPreStep(agent, [userMsg('Keep this latest human instruction!')], 2, 1);
  session.append(
    'user/message',
    {
      id: randomUUID(),
      role: 'user',
      content: [{ type: 'text', text: 'Avoid repeating the same tool call.' }],
      source: { kind: 'repeat-tool-reminder', form: 'notice', summary: 'bash × 3' },
    },
    { surfaceOp: 'append' },
  );
  const penroTool = tools.get('penro_context')!;
  const lookup = { action: 'find', queries: ['latest human instruction'] };
  const lookupCall = startTool(session, 2, 1, 'pc_find_human', 'penro_context', lookup);
  const lookupResult = await penroTool.execute(lookup, execution(agent, lookupCall));
  finishTool(session, lookupCall, lookupResult.text);
  const before = capturedCore!.view();
  await runPreStep(agent, [], 2, 2);
  // Mid-conversation system message must NOT appear as a selectable Penro node
  assert.ok(!before.some((n) => JSON.stringify(n.messages ?? '').includes('Updated host system rule')));

  // Attempting to delete the latest human instruction MUST fail even though repeat-tool-reminder sits after it
  const humanNode = before.find((n) => JSON.stringify(n.messages ?? '').includes('Keep this latest human instruction!'))!;
  assert.ok(humanNode);
  const badArgs = { action: 'replace', changes: [{ start_id: humanNode.id, text: null }] };
  const badCall = startTool(session, 2, 2, 'pc_del_human', 'penro_context', badArgs);
  await assert.rejects(() => penroTool.execute(badArgs, execution(agent, badCall)), /Latest user request is protected/);
  finishTool(session, badCall, 'Latest user request is protected', true);
  await runPreStep(agent, [], 2, 3);

  // Compressing the parallel tool group must replace BOTH pruned result A AND result B (no orphaned tool result!)
  const parallelGroup = before.find((n) => JSON.stringify(n.messages ?? '').includes('cat a.txt'))!;
  const okArgs = { action: 'replace', changes: [{ start_id: parallelGroup.id, text: 'Checked a.txt and b.txt.' }] };
  const okCall = startTool(session, 2, 3, 'pc_fold_parallel', 'penro_context', okArgs);
  const out = await penroTool.execute(okArgs, execution(agent, okCall));
  finishTool(session, okCall, out.text);

  await runPreStep(agent, [], 2, 4);
  const derived = session.deriveMessages();
  assert.ok(!derived.some((m) => m.role === 'tool' && (m.toolCallId === 'call_a' || m.toolCallId === 'call_b')), 'neither parallel result may be orphaned');
  assert.ok(session.surface.nodes.includes(midSys.seq), 'mid-conversation system message stays intact');
  assert.ok(derived.some((m) => /<penro_summary/.test(m.content[0]?.text ?? '')));

  // Real DSH 0.3.0-rc.4 spill footers are skipped without double-offloading
  const hugeSpill = 'x'.repeat(25000) + '\n\n(25000 bytes omitted. Full formatted result stored at: /tmp/spill.txt. Use read.)';
  const spillCall = startTool(session, 2, 4, 'spill', 'bash', { command: 'cat big.log' });
  const postSpill = await runPostExecute(agent, spillCall, { isError: false, content: [{ type: 'text', text: hugeSpill }] });
  assert.equal(postSpill.content, undefined);
  finishTool(session, spillCall, hugeSpill);

  const hugeBashTrunc = 'x'.repeat(25000) + '\n[output truncated; full output: /tmp/bash.log]';
  await runPreStep(agent, [], 2, 5);
  const truncCall = startTool(session, 2, 5, 'trunc', 'bash', { command: 'cat big.log' });
  const postBashTrunc = await runPostExecute(agent, truncCall, { isError: false, content: [{ type: 'text', text: hugeBashTrunc }] });
  assert.equal(postBashTrunc.content, undefined);
  finishTool(session, truncCall, hugeBashTrunc);

  // Forked child session inheriting a parent's <penro_summary> (unknown replacementId) must NOT throw on sync
  const forkCordis = createFakeCordis();
  const forkSession = forkCordis.createSession('dsh-fork-child', workspace, 128000, 2);
  forkSession.append(
    'user/message',
    {
      id: randomUUID(),
      role: 'user',
      content: [{ type: 'text', text: '<penro_summary id="x000099">Inherited summary from parent</penro_summary>' }],
      source: { kind: 'penro-loop', replacementId: 'x000099' },
    },
    { surfaceOp: 'append' },
  );
  // Inherited assistant event (seq 1 < inheritedEventCount 2) must not be replayed as child usage
  forkSession.append(
    'assistant/message',
    { turn: 1, step: 1, message: assistantMsg([{ type: 'text', text: 'parent reply' }]), usage: { inputTokens: 50000, outputTokens: 100 } },
    { surfaceOp: 'append' },
  );
  let forkCore: PenroLoop | undefined;
  createDshPlugin({ dshHome: directory, onCore: (c) => { forkCore = c; } }).apply(forkCordis.ctx);
  await forkCordis.runPreStep({ session: forkSession, options: { provider: 'mock', model: 'gpt-6-astra' } }, [userMsg('Child prompt')], 2, 1);
  assert.equal(forkCore!.status().requests, 0);
});

test('DSH isolation, reload disposers, owner auth, watermarked hydration, and urgent/throttle notices', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, routes, createSession, runPreStep } = createFakeCordis();
  const plugin = createDshPlugin({ dshHome: directory, reserveTokens: 8000 });
  plugin.apply(ctx);

  // Reloading plugin after Cordis effect disposal must NOT throw duplicate route error
  ctx.disposeAll();
  plugin.apply(ctx);
  const statusRoute = routes.get('/api/penro-loop/status')!;
  const actionRoute = routes.get('/api/penro-loop/action')!;

  // Non-owner peer is rejected with 403
  const forbidden = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=s1', undefined, {
    principal: { kind: 'guest' },
  });
  assert.equal(forbidden.statusCode, 403);

  // Invalid sessionId returns 400 and unknown sessionId on POST returns 404 (no directory created)
  const badId = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=../escape');
  assert.equal(badId.statusCode, 400);
  const missingSession = await callRoute(actionRoute, 'POST', '/api/penro-loop/action', {
    sessionId: 'nonexistent-session',
    action: 'preset',
    preset: 'paper-v1',
  });
  assert.equal(missingSession.statusCode, 404);

  // Cross-session preset isolation: changing preset on session A never mutates session B
  createSession('iso-a', workspace, 8000);
  createSession('iso-b', workspace, 8000);
  // Verify reserveTokens === rawWindow (8000 === 8000) does NOT fall back to 112000
  const actA = await callRoute(actionRoute, 'POST', '/api/penro-loop/action', {
    sessionId: 'iso-a',
    action: 'preset',
    preset: 'experimental',
  });
  assert.equal(actA.statusCode, 200);
  assert.equal(actA.json.preset, 'experimental');
  const snapB = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=iso-b');
  assert.equal(snapB.json.preset, 'latest', 'session B must keep default preset');

  // First event initializing state via session/event must NOT double-count requests (watermark check)
  const sessC = createSession('iso-c', workspace, 8000);
  sessC.append(
    'assistant/message',
    { turn: 1, step: 1, message: assistantMsg([{ type: 'text', text: 'first' }]), usage: { inputTokens: 7800, outputTokens: 100 } },
    { surfaceOp: 'append' },
  );
  const snapC = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=iso-c');
  assert.equal(snapC.json.status.requests, 1, 'must count initial assistant event once, not twice');

  // Durable notices are throttled per turn and urgent ("Context space is low") is classified as urgent
  const urgentSess = createSession('iso-urgent', workspace, 10000);
  const urgentAgent = { session: urgentSess, options: { provider: 'mock', model: 'gpt-6-astra' } };
  urgentSess.append('user/message', userMsg('Big obsolete turn ' + 'word '.repeat(2500)), { surfaceOp: 'append' });
  urgentSess.append(
    'assistant/message',
    { turn: 1, step: 1, message: assistantMsg([{ type: 'text', text: 'turn 1 complete' }]), usage: { inputTokens: 6000, outputTokens: 100 } },
    { surfaceOp: 'append' },
  );
  urgentSess.append('user/message', userMsg('Current active request'), { surfaceOp: 'append' });
  urgentSess.append(
    'assistant/message',
    { turn: 2, step: 1, message: assistantMsg([{ type: 'text', text: 'working' }]), usage: { inputTokens: 9600, outputTokens: 100 } },
    { surfaceOp: 'append' },
  );
  const dec1 = await runPreStep(urgentAgent, [userMsg('Continue')], 3, 1);
  assert.equal(dec1.messages.length, 2, 'first step of turn 3 appends one urgent notice');
  const snapUrgent = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=iso-urgent');
  assert.equal(snapUrgent.json.noticeKind, 'urgent');
  // Back-to-back pre-step with no intervening work must not stack a duplicate tail notice
  const dec2 = await runPreStep(urgentAgent, [], 3, 2);
  assert.equal(dec2.messages.length, 0, 'back-to-back tail notice must not stack');
});

test('DSH footer notice kind ignores urgent words outside the notice header', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, routes, createSession, runPreStep } = createFakeCordis();
  createDshPlugin({ dshHome: directory, reserveTokens: 16384 }).apply(ctx);
  const statusRoute = routes.get('/api/penro-loop/status')!;
  const session = createSession('dsh-notice-kind', workspace, 144384);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  session.append('user/message', userMsg('a'), { surfaceOp: 'append' });
  session.append('assistant/message', {
    turn: 1,
    step: 1,
    message: assistantMsg([{ type: 'text', text: 'urgent ' + 'b'.repeat(40000) }]),
    usage: { inputTokens: 12000, outputTokens: 100 },
  }, { surfaceOp: 'append' });
  session.append('user/message', userMsg('c'), { surfaceOp: 'append' });
  let notice: AnyObj | undefined;
  for (let turn = 2; turn <= 14 && !notice; turn++) {
    const dec = await runPreStep(agent, [], turn, 1);
    if (dec.messages.length) notice = dec.messages.at(-1);
  }
  assert.ok(notice, 'expected a normal context notice');
  const text = JSON.stringify(notice);
  assert.match(text, /<penro_notice>/);
  assert.match(text, /urgent/i);
  const snap = await callRoute(statusRoute, 'GET', '/api/penro-loop/status?sessionId=dsh-notice-kind');
  assert.equal(snap.json.noticeKind, 'notice');
});

test('DSH client script resets busy and guards stale actions across session switches', () => {
  const source = readFileSync(join(process.cwd(), 'integrations', 'dsh-client.js'), 'utf8');
  assert.match(source, /const actionGenRef = useRef\(0\)/);
  assert.match(source, /actionGenRef\.current \+= 1;[\s\S]*setBusy\(false\);/);
  assert.match(source, /sessionRef\.current === targetSession && actionGenRef\.current === actionGen\) setBusy\(false\)/);
});

test('DSH penro_context reports actionable errors when queries and changes are mixed', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, tools, createSession } = createFakeCordis();
  createDshPlugin({ dshHome: directory }).apply(ctx);
  const penroTool = tools.get('penro_context')!;
  const session = createSession('dsh-arg-check', workspace);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  for (const [args, pattern] of [
    [{ action: 'replace', queries: ['old'], changes: [] }, /action="replace" requires "changes", not "queries"/],
    [{ action: 'find', changes: [{ start_id: 'r000001', text: 'x' }] }, /action="find" requires "queries", not "changes"/],
    [{ action: 'find', queries: ['old'], changes: [{ start_id: 'r000001', text: 'x' }] }, /omit "changes" when action is "find"/],
    [{ action: 'replace', queries: ['old'], changes: [{ start_id: 'r000001', text: 'x' }] }, /omit "queries" when action is "replace"/],
    [{ action: 'find', queries: ['old'], extra: true }, /unexpected field\(s\) "extra" \(allowed: action, queries, changes\)/],
  ] as const) {
    await assert.rejects(penroTool.execute(args, { callId: 'c1', agent }), pattern);
  }
  for (const changes of [null, []] as const) {
    const findArgs = Object.freeze({ action: 'find', queries: ['old'], changes });
    assert.equal((await penroTool.execute(findArgs, { callId: 'c-find', agent })).status, 'context_lookup');
    assert.equal(findArgs.changes, changes);
  }
  await assert.rejects(
    penroTool.execute(Object.assign(Object.create({ queries: ['old'] }), { action: 'find' }), { callId: 'inh-find', agent }),
    /Supply 1–8 nonempty literal search phrases/,
  );
  await assert.rejects(
    penroTool.execute(Object.assign(Object.create({ changes: [{ start_id: 'r000001', text: 'leaked' }] }), { action: 'replace' }), { callId: 'inh-replace', agent }),
    /No selected changes/,
  );
});

test('DSH penro_context accepts strict-schema replace placeholders and false/null optional flags', async (t) => {
  const { workspace, directory } = tmpSession(t);
  const { ctx, tools, emit, createSession, execution, runPreStep } = createFakeCordis();
  let capturedCore: PenroLoop | undefined;
  createDshPlugin({ dshHome: directory, onCore: core => capturedCore = core }).apply(ctx);
  const penroTool = tools.get('penro_context')!;
  const session = createSession('dsh-placeholder-replace', workspace);
  const agent = { session, options: { provider: 'mock', model: 'gpt-6-astra' } };
  await emit('agent/created', { agent, source: 'startup' });
  session.append('user/message', userMsg('Old task'), { surfaceOp: 'append' });
  session.append('assistant/message', { turn: 1, step: 1, message: assistantMsg([{ type: 'text', text: 'Verbose log output' }]) }, { surfaceOp: 'append' });
  await runPreStep(agent, [userMsg('Compact old work')], 2, 1);
  const findArgs = Object.freeze({ action: 'find', queries: ['Verbose log output'], changes: [] });
  const findCall = startTool(session, 2, 1, 'pc_find_ph', 'penro_context', findArgs);
  const lookup = await penroTool.execute(findArgs, execution(agent, findCall));
  assert.equal(lookup.status, 'context_lookup');
  finishTool(session, findCall, lookup.text);
  await runPreStep(agent, [], 2, 2);
  const targetId = capturedCore!.find(['Verbose log output'])[0].id;
  const replaceArgs = {
    action: 'replace',
    queries: null,
    changes: [{ start_id: targetId, end_id: null, text: 'Logs summarized.', correction: false, override: false }],
  };
  const replaceCall = startTool(session, 2, 2, 'pc_replace_ph', 'penro_context', replaceArgs);
  const prepared = await penroTool.execute(replaceArgs, execution(agent, replaceCall));
  assert.equal(prepared.status, 'prepared');
  finishTool(session, replaceCall, prepared.text);
  await runPreStep(agent, [], 2, 3);
  assert.equal(session.batchAppends, 1);
  assert.equal(capturedCore!.status().local_compaction_count, 1);
});
