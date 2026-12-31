import { createHash } from 'node:crypto';
import { currentIds, editOutputs, replayEdits, type HostReplay, type State } from './messages.ts';
import type { Storage } from './storage.ts';

export interface HistoryPoint {
  commit?: string;
  through?: string;
}

/** Read a saved version, or the moment a message first entered the conversation. */
export function readPoint(
  current: State,
  storage: Storage,
  point: HistoryPoint,
  _replay?: HostReplay,
): State {
  let state = point.commit ? storage.readVersion(point.commit) : structuredClone(current);
  if (!point.through) return state;
  let id = point.through;
  if (!state.nodes[id]) {
    const found = storage.nodeById(id);
    if (found) state.nodes[found.id] = found;
  }
  if (!state.nodes[id]) {
    const host = Object.values(state.nodes).find((node) => node.hostKey === id && node.text !== undefined);
    if (host) id = host.id;
  }
  if (!state.nodes[id]) {
    const matches = Object.values(state.nodes).filter((node) =>
      node.messages?.some((message) => message.id === id),
    );
    const node = matches.find((node) =>
      node.messages?.some((message) => message.id === id && !message.calls?.length),
    );
    if (!node && matches.length)
      throw new Error(
        'This assistant message starts tool calls. Choose a completed tool-result message or its current pair ID as the history boundary.',
      );
    if (!node) throw new Error(`Unknown historical message: ${id}`);
    if (node.messages!.at(-1)!.id !== id)
      throw new Error(
        'History boundary is inside a contiguous tool block; choose its last result or complete block ID.',
      );
    id = node.id;
  }
  if (!state.nodes[id].complete) throw new Error('Select a completed message or complete tool group.');

  if (!point.commit && state.nodes[id].messages && !state.nodes[id].receiptFrom) {
    const { commit: _commit, ...withoutCommit } = state.nodes[id];
    const expectedKey = createHash('sha256').update(JSON.stringify(withoutCommit)).digest('hex');
    const prior = storage.historyPoint(id, expectedKey);
    if (!prior) throw new Error(`No historical position for message: ${id}`);
    state = prior;
  } else if (!point.commit) {
    const commit = storage.versionAtNode(id, true);
    if (!commit) throw new Error(`No version contains summary: ${id}`);
    state = storage.readVersion(commit);
  }

  const pointReplay: HostReplay | undefined = state.strict
    ? { strict: true, scope: state.scope }
    : undefined;
  const { ids: visible, edits: applied } = replayEdits(state, pointReplay);
  const end = visible.indexOf(id);
  const rawEnd = state.base.indexOf(id);
  if (end < 0 && (!pointReplay?.strict || rawEnd < 0))
    throw new Error('The selected message is not visible at this version.');
  const prefix = end < 0 ? undefined : visible.slice(0, end + 1);
  const needed = new Set(prefix);
  for (const edit of applied.toReversed()) {
    if (editOutputs(edit).some((output) => needed.has(output)))
      for (const source of edit.sources) needed.add(source);
  }
  const last = prefix ? state.base.findLastIndex((source) => needed.has(source)) : rawEnd;
  state.base = state.base.slice(0, last + 1);
  const produced = new Set(state.base);
  const batches = new Map<string, State['edits']>();
  if (pointReplay?.strict) for (const edit of applied) {
    if (edit.batch === undefined) continue;
    const members = batches.get(edit.batch);
    if (members) members.push(edit);
    else batches.set(edit.batch, [edit]);
  }
  const keptBatches = new Map<string, boolean>();
  const withinCut = (edit: State['edits'][number]) => {
    if (edit.insertAfter && prefix && (!edit.replacement || !needed.has(edit.replacement))) return false;
    const receiptAt = prefix && edit.receiptNode ? visible.indexOf(edit.receiptNode) : -1;
    return (receiptAt < 0 || receiptAt <= end) && edit.sources.every((source) => produced.has(source));
  };
  state.edits = applied.filter((edit) => {
    const members = edit.batch === undefined ? undefined : batches.get(edit.batch);
    if (members) {
      const batch = edit.batch!;
      const prior = keptBatches.get(batch);
      if (prior !== undefined) return prior;
      const keep = members.every(withinCut);
      keptBatches.set(batch, keep);
      if (keep) members.forEach((member) => editOutputs(member).forEach((output) => produced.add(output)));
      return keep;
    }
    if (!withinCut(edit)) return false;
    editOutputs(edit).forEach((output) => produced.add(output));
    return true;
  });
  const selected = retainedState(state, pointReplay);
  if (prefix) {
    const selectedIds = currentIds(selected, pointReplay);
    const keptOrders = new Set(selected.edits.map((edit) => edit.order));
    const omittedBatch = [...batches.values()].some((members) => members.some((edit) => !keptOrders.has(edit.order)));
    if (!omittedBatch && (selectedIds.length !== prefix.length || selectedIds.some((node, i) => node !== prefix[i])))
      throw Error('Cannot isolate the selected historical prefix.');
  }
  return selected;
}

/** Copy only the selected past and its sources; the parent's future stays there. */
export function retainedState(state: State, host?: HostReplay): State {
  const replay = replayEdits(state, host);
  const edits = replay.edits;
  const keep = new Set<string>();
  function include(id: string): void {
    if (keep.has(id) || !state.nodes[id]) return;
    keep.add(id);
    state.nodes[id].sources.forEach(include);
  }
  state.base.forEach(include);
  edits.forEach((edit) => {
    edit.sources.forEach(include);
    editOutputs(edit).forEach(include);
  });
  const nodes = Object.fromEntries([...keep].map((id) => [id, state.nodes[id]]));
  const calls = new Set(
    Object.values(nodes).flatMap((node) => node.messages?.flatMap((message) => message.calls ?? []) ?? []),
  );
  const receipts = Object.fromEntries(
    Object.entries(state.receipts ?? {}).filter(([call]) => calls.has(call)),
  );
  const receiptMeta = Object.fromEntries(
    Object.entries(state.receiptMeta ?? {}).filter(([call]) => calls.has(call)),
  );
  const omittedCalls = state.omittedCalls?.filter((call) => calls.has(call));
  return { ...state, base: [...state.base], nodes, edits, receipts, receiptMeta, omittedCalls };
}
