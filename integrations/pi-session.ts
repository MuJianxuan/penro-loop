import { ManagedPenroLoop } from '../src/managed.ts';
import type { ContextOptions } from '../src/spi.ts';
import { SessionCache } from './pi-cache.ts';

function counters(cache: SessionCache) {
  const initial = {
    compaction_count: 0, local_compaction_count: 0, native_compaction_count: 0,
    append_count: 0, fold_count: 0, delete_count: 0, compactionSavedTokens: 0,
    bash_ingress_offload_count: 0, bash_ingress_saved_tokens: 0,
  };
  const saved = cache.read() as typeof initial | undefined;
  if (!saved) return initial;
  const keys = Object.keys(initial) as (keyof typeof initial)[];
  if (!keys.every(k => Number.isSafeInteger(saved[k]) && saved[k] >= 0) ||
      saved.compaction_count !== saved.local_compaction_count + saved.native_compaction_count ||
      saved.local_compaction_count !== saved.append_count + saved.fold_count + saved.delete_count) return initial;
  for (const key of keys) initial[key] = saved[key];
  return initial;
}

export class PiSession extends ManagedPenroLoop {
  private readonly cache: SessionCache;
  private readonly base: ReturnType<typeof counters>;

  constructor(options: ContextOptions) {
    super(options);
    this.cache = new SessionCache(options.directory, options.session, 'counters');
    this.base = counters(this.cache);
  }

  resetUserTurns(count: number): void {
    if (count) this.measured(() => {
      for (let i = 0; i < count; i++) this.engine.userTurn();
    });
  }

  private totals(live: ReturnType<ManagedPenroLoop['status']>) {
    const totals = { ...this.base };
    for (const key of Object.keys(totals) as (keyof typeof totals)[]) totals[key] += live[key];
    return totals;
  }

  override status() {
    const live = super.status();
    const totals = this.totals(live);
    const savedTokens = totals.compactionSavedTokens + totals.bash_ingress_saved_tokens;
    return { ...live, ...totals, savedTokens,
      logicalInput: live.input === undefined ? undefined : live.input + savedTokens };
  }

  override replace(...args: Parameters<ManagedPenroLoop['replace']>) {
    const result = super.replace(...args);
    this.cache.write(this.totals(this.legacyStatus()));
    return result;
  }

  override nativeCompacted(...args: Parameters<ManagedPenroLoop['nativeCompacted']>) {
    super.nativeCompacted(...args);
    this.cache.write(this.totals(this.legacyStatus()));
  }

  override maybeOffloadToolOutput(...args: Parameters<ManagedPenroLoop['maybeOffloadToolOutput']>) {
    const result = super.maybeOffloadToolOutput(...args);
    if (result) this.cache.write(this.totals(this.legacyStatus()));
    return result;
  }
}
