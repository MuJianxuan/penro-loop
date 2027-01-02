const id = { type: 'string', pattern: '^[rx][0-9]{6,}$' };
const string = { type: 'string', minLength: 1 };
const nullable = (inner: Record<string, unknown>, description?: string) => ({
  anyOf: [inner, { type: 'null' }],
  ...(description ? { description } : {}),
});
function object(properties: Record<string, unknown>, required: string[]) {
  return { type: 'object', properties, required, additionalProperties: false };
}
const correctionFields = {
  correction: nullable(
    { type: 'boolean' },
    'Omit unless experimental preset. Append a factual correction to one summary at the tail.',
  ),
  override: nullable(
    { type: 'boolean' },
    'Omit unless experimental preset. Permit a non-shrinking in-place summary rewrite.',
  ),
};
function schema() {
  const fields = {
    start_id: { ...id, description: 'First group ID in current order.' },
    end_id: nullable(id, 'Inclusive last group ID. Omit for one group.'),
    text: {
      anyOf: [string, { type: 'null' }],
      description: 'Concise plain-text summary, or null to delete the range.',
    },
    ...correctionFields,
  };
  return object(
    {
      action: { type: 'string', enum: ['find', 'replace'], description: 'find to search; replace to compact or delete.' },
      queries: nullable(
        { type: 'array', maxItems: 8, items: string },
        'For action="find" only. Omit this field when action="replace".',
      ),
      changes: nullable(
        { type: 'array', items: object(fields, ['start_id', 'text']) },
        'For action="replace" only. Omit this field when action="find".',
      ),
    },
    ['action'],
  );
}
export const tool = {
  description:
    'Find complete groups in the current context or condense disjoint ranges of obsolete work. Use for a penro_notice cleanup or folding call, or clearly obsolete work; skip if finishing soon or too little is obsolete. Call alone. For find, omit changes. For replace, omit queries. A successful replace leaves a receipt.',
  schema: schema(),
};

const ALLOWED_TOOL_KEYS: ReadonlySet<string> = new Set(['action', 'queries', 'changes']);
const CHANGE_KNOWN_FIELDS = ['start_id', 'end_id', 'text', 'correction', 'override'] as const;
const CHANGE_KNOWN_SET: ReadonlySet<string> = new Set(CHANGE_KNOWN_FIELDS);
const SNAPSHOTTED_CHANGES = new WeakSet<readonly unknown[]>();

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

const own = (record: Record<string, unknown>, key: string): unknown => {
  const desc = Object.getOwnPropertyDescriptor(record, key);
  return desc ? (desc.get ? desc.get.call(record) : desc.value) : undefined;
};

function isEmptyDirectionalField(value: unknown): boolean {
  return value === undefined || value === null || (Array.isArray(value) && value.length === 0);
}

function snapshotArray(values: readonly unknown[]): readonly unknown[] {
  return Object.freeze(
    Array.from({ length: values.length }, (_, i) => {
      const desc = Object.getOwnPropertyDescriptor(values, i);
      return desc ? (desc.get ? desc.get.call(values) : desc.value) : undefined;
    }),
  );
}

/** Freeze an own-property single-read snapshot of `changes` so preflight, archive, SPI, and UI never reread getters or see prototype properties. */
export function snapshotChangeInputs(changes: unknown): unknown {
  if (!Array.isArray(changes) || SNAPSHOTTED_CHANGES.has(changes)) return changes;
  const seen = new Map<Record<string, unknown>, Record<string, unknown>>();
  const copy = Array.from({ length: changes.length }, (_, i) => {
    const entryDesc = Object.getOwnPropertyDescriptor(changes, i);
    const item = entryDesc ? (entryDesc.get ? entryDesc.get.call(changes) : entryDesc.value) : undefined;
    if (!isRecord(item)) return item;
    const cached = seen.get(item);
    if (cached) return cached;
    const record: Record<string, unknown> = {};
    let hasUnknown = false;
    for (const key of Object.keys(item)) {
      if (!CHANGE_KNOWN_SET.has(key)) {
        hasUnknown = true;
        Object.defineProperty(record, key, { value: undefined, enumerable: true });
      }
    }
    if (!hasUnknown) {
      const ownKnown = CHANGE_KNOWN_FIELDS.filter((key) => Object.hasOwn(item, key));
      for (const key of ownKnown) {
        const desc = Object.getOwnPropertyDescriptor(item, key);
        if (!desc) continue;
        const value = desc.get ? desc.get.call(item) : desc.value;
        Object.defineProperty(record, key, { value, enumerable: true });
      }
    }
    Object.freeze(record);
    seen.set(item, record);
    return record;
  });
  Object.freeze(copy);
  SNAPSHOTTED_CHANGES.add(copy);
  return copy;
}

export type ParsedPenroContextArgs =
  | { readonly action: 'find'; readonly queries: unknown }
  | { readonly action: 'replace'; readonly changes: unknown };

/** Validate & extract own-property `penro_context` payload across host adapters without mutating `args`. */
export function parsePenroContextArgs(args: unknown): ParsedPenroContextArgs {
  if (!isRecord(args)) {
    throw Error('Invalid penro_context arguments: expected an object with action ("find" or "replace").');
  }
  const unexpected = Object.keys(args).filter((key) => !ALLOWED_TOOL_KEYS.has(key));
  if (unexpected.length) {
    const shown = unexpected
      .slice(0, 3)
      .map((key) => JSON.stringify(key.length > 48 ? key.slice(0, 48) + '...' : key));
    const more = unexpected.length > 3 ? `, +${unexpected.length - 3} more` : '';
    throw Error(
      `Invalid penro_context arguments: unexpected field(s) ${shown.join(', ')}${more} (allowed: action, queries, changes).`,
    );
  }
  const action = own(args, 'action');
  if (action !== 'find' && action !== 'replace') {
    throw Error('Invalid penro_context action: expected "find" or "replace".');
  }
  const [needed, extra] =
    action === 'find' ? (['queries', 'changes'] as const) : (['changes', 'queries'] as const);
  const neededVal = own(args, needed);
  if (!isEmptyDirectionalField(own(args, extra))) {
    if (isEmptyDirectionalField(neededVal)) {
      throw Error(`Invalid penro_context arguments: action="${action}" requires "${needed}", not "${extra}".`);
    }
    throw Error(
      `Invalid penro_context arguments: omit "${extra}" when action is "${action}" (pass only action and ${needed}).`,
    );
  }
  if (action === 'replace' && (!Array.isArray(neededVal) || !neededVal.length)) throw Error('No selected changes');
  return action === 'find'
    ? Object.freeze({ action, queries: Array.isArray(neededVal) && neededVal.length <= 8 ? snapshotArray(neededVal) : neededVal })
    : Object.freeze({ action, changes: snapshotChangeInputs(neededVal) });
}

/** Validate shared `penro_context` envelope & mutually exclusive fields across host adapters. */
export function validatePenroContextArgs(args: unknown): 'find' | 'replace' {
  return parsePenroContextArgs(args).action;
}
