import type { UnifiedExpectedValueEngine } from './engine.ts';
import type { Edit, Node } from './messages.ts';

export type ManagedHost = 'pi' | 'dsh';
export type CompactionObservation = Parameters<UnifiedExpectedValueEngine['compacted']>[0];

export interface HostedBinding {
  host: ManagedHost;
  callId: string;
  assistant: string;
  position?: unknown;
}

export interface HostedIntent extends HostedBinding {
  id: string;
  session: string;
  text: string;
  expectedActive?: string;
  self: string;
  assistantHash: string;
  changes: Edit[];
  summaries: Node[];
  facts: Record<string, string>;
  receipt: string;
  receiptNode?: string;
  observation?: CompactionObservation;
}

export interface HostedReady {
  result: string;
  boundary?: string;
  selfFact: string;
  evidence?: unknown;
}

export interface HostedPreview {
  id: string;
  result: string;
  boundary?: string;
  receipt: string;
  changes: Edit[];
  messages: Node[];
}

export interface HostedEntry {
  intent: HostedIntent;
  ready?: HostedReady;
  status: 'prepared' | 'ready' | 'adopted' | 'stopped';
  commit?: string;
  reason?: string;
}

export interface AdoptedPreview {
  key: string;
  savedTokens: number;
  ref: string;
}

export type ManagedRecord =
  | { action: 'prepare'; intent: HostedIntent }
  | { action: 'ready'; id: string; ready: HostedReady }
  | { action: 'stop'; id: string; reason: string }
  | { action: 'offload'; preview: AdoptedPreview };

export type ManagedAdoption =
  | { action: 'commit'; id: string }
  | { action: 'quarantine'; id: string; reason: string };
