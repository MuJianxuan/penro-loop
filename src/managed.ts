import { randomUUID } from 'node:crypto';
import { fixed } from './catalog.ts';
import type { HostedBinding, HostedIntent, HostedPreview, HostedReady } from './managed-records.ts';
import type { Replacement } from './archive.ts';
import { prepareOffload, type ToolOutput, type ToolPreview } from './offload.ts';
import { PenroLoop, type ContextOptions } from './spi.ts';

export type { HostedEntry, HostedIntent, HostedPreview } from './managed-records.ts';

const zero = () => ({
  compaction_count: 0, local_compaction_count: 0, native_compaction_count: 0,
  append_count: 0, fold_count: 0, delete_count: 0, compactionSavedTokens: 0,
  bash_ingress_offload_count: 0, bash_ingress_saved_tokens: 0,
});
type Totals = ReturnType<typeof zero>;
const keys = Object.keys(zero()) as (keyof Totals)[];
const nativePrefix = 'managed-native:';

function countCommit(totals: Totals, intent: HostedIntent, delta: 1 | -1) {
  const observation = intent.observation;
  if (!observation || typeof observation === 'number' || observation.kind === 'native') return;
  totals.compaction_count += delta;
  totals.local_compaction_count += delta;
  totals[`${observation.kind}_count`] += delta;
  totals.compactionSavedTokens += delta * Math.max(0, (observation.removedTokens ?? 0) -
    observation.newSummaryTokens.reduce((sum, n) => sum + n, 0));
}

export class ManagedPenroLoop extends PenroLoop {
  private readonly durable = zero();
  private readonly observed = zero();
  private readonly previews = new WeakMap<HostedPreview, HostedReady>();

  constructor(options: ContextOptions) {
    super(options);
    for (const entry of this.runtime.storage.hostedEntries()) {
      if (entry.status === 'adopted') countCommit(this.durable, entry.intent, 1);
    }
    for (const preview of this.runtime.storage.adoptedOffloads()) {
      this.durable.bash_ingress_offload_count++;
      this.durable.bash_ingress_saved_tokens += preview.savedTokens;
    }
    const native = this.runtime.storage.allNativeKeys().filter((key) => key.startsWith(nativePrefix)).length;
    this.durable.compaction_count += native;
    this.durable.native_compaction_count = native;
  }

  prepareHosted(changes: Replacement[], binding: HostedBinding): HostedIntent {
    return this.measured(() => {
      const planned = this.resolveReplacement(changes, binding.callId);
      const intent = this.runtime.describeHosted(planned.plan.prepared, binding, randomUUID());
      intent.observation = this.compactionObservation(planned, planned.plan.prepared.messages);
      for (const { path, body } of planned.plan.artifacts) fixed(path, body);
      this.runtime.storage.recordManaged({ action: 'prepare', intent: structuredClone(intent) });
      return intent;
    });
  }

  hostedEntry(id: string) {
    const entry = this.runtime.storage.hostedEntry(id);
    return entry && structuredClone(entry);
  }

  hostedEntries(host: HostedBinding['host']) {
    return Array.from(this.runtime.storage.hostedEntries())
      .filter((entry) => entry.intent.host === host).map((entry) => structuredClone(entry));
  }

  previewHosted(id: string, result: string, boundary?: string): HostedPreview {
    const entry = this.runtime.storage.hostedEntry(id);
    if (entry?.status !== 'prepared') throw Error('No executable prepared replacement for this result.');
    const { ready, changes, messages } = this.runtime.previewHosted(entry.intent, result, boundary);
    const preview = { id, result, boundary, changes, messages, receipt: entry.intent.receipt };
    this.previews.set(preview, ready);
    return preview;
  }

  stageHosted(preview: HostedPreview, evidence?: unknown): void {
    const ready = this.previews.get(preview);
    if (!ready || this.runtime.storage.hostedEntry(preview.id)?.status !== 'prepared')
      throw Error('The staged host settlement is stale.');
    this.previews.delete(preview);
    this.runtime.storage.recordManaged({ action: 'ready', id: preview.id, ready: { ...ready, evidence: structuredClone(evidence) } });
  }

  commitHosted(id: string) {
    return this.measured(() => {
      const entry = this.runtime.storage.hostedEntry(id);
      if (entry?.status === 'adopted' && entry.commit) {
        return { messages: this.view(), changes: structuredClone(entry.intent.changes), commit: entry.commit, receipt: entry.intent.receipt };
      }
      if (entry?.status !== 'ready' || !entry.ready) throw Error('No verified pending host settlement.');
      const result = this.runtime.commitHosted(entry.intent, entry.ready);
      countCommit(this.durable, entry.intent, 1);
      if (entry.intent.observation) {
        this.recordCompaction(entry.intent.observation);
        countCommit(this.observed, entry.intent, 1);
      }
      this.safeRefresh();
      return result;
    });
  }

  stopHosted(id: string, reason: string): void {
    const status = this.runtime.storage.hostedEntry(id)?.status;
    if (status !== 'prepared' && status !== 'ready') return;
    this.runtime.storage.recordManaged({ action: 'stop', id, reason });
    this.runtime.reportDegraded(id, reason);
  }

  quarantineHosted(id: string, reason: string): void {
    const entry = this.runtime.storage.hostedEntry(id);
    if (entry?.status !== 'adopted') return;
    this.runtime.quarantineHosted(id, reason);
    countCommit(this.durable, entry.intent, -1);
    this.runtime.reportDegraded(id, reason);
    this.safeRefresh();
  }

  quarantineLegacy(callId: string, assistantMessageId: string): boolean {
    const quarantined = this.runtime.quarantineLegacy(callId, assistantMessageId);
    if (quarantined) {
      this.runtime.reportDegraded(callId, 'Archived replacement was disabled because the original host result failed.');
      this.safeRefresh();
    }
    return quarantined;
  }

  prepareToolPreview(event: ToolOutput) {
    if (event.isError) return;
    return this.measured(() => prepareOffload(this.engine, this.runtime.storage.directory, this.archive, this.options.workspace, event));
  }

  acceptToolPreview(key: string, preview: ToolPreview): boolean {
    const storage = this.runtime.storage;
    if (storage.hasOffload(key)) return false;
    const savedTokens = Math.round(preview.savedTokens);
    if (!Number.isSafeInteger(savedTokens) || savedTokens <= 0) return false;
    storage.recordManaged({ action: 'offload', preview: { key, savedTokens, ref: preview.ref } });
    this.engine.recordBashIngressOffload(savedTokens, preview.ref);
    for (const totals of [this.durable, this.observed]) {
      totals.bash_ingress_offload_count++;
      totals.bash_ingress_saved_tokens += savedTokens;
    }
    return true;
  }

  override nativeCompacted(saved?: Parameters<PenroLoop['nativeCompacted']>[0]) {
    const original = saved?.checkpointId ?? saved?.key;
    if (!saved || !original) return super.nativeCompacted(saved);
    const checkpointId = nativePrefix + original;
    if (this.runtime.hasNativeKey(original) || this.runtime.hasNativeKey(checkpointId)) return;
    super.nativeCompacted({ ...saved, checkpointId });
    for (const totals of [this.durable, this.observed]) {
      totals.native_compaction_count++;
      totals.compaction_count++;
    }
  }

  managedTotals() {
    return { ...this.durable, savedTokens: this.durable.compactionSavedTokens + this.durable.bash_ingress_saved_tokens };
  }

  legacyStatus() {
    const legacy = super.status();
    for (const key of keys) legacy[key] -= this.observed[key];
    legacy.savedTokens = legacy.compactionSavedTokens + legacy.bash_ingress_saved_tokens;
    legacy.logicalInput = legacy.input === undefined ? undefined : legacy.input + legacy.savedTokens;
    return legacy;
  }

  override status() {
    const status = this.legacyStatus();
    for (const key of keys) status[key] += this.durable[key];
    status.savedTokens = status.compactionSavedTokens + status.bash_ingress_saved_tokens;
    status.logicalInput = status.input === undefined ? undefined : status.input + status.savedTokens;
    return status;
  }
}
