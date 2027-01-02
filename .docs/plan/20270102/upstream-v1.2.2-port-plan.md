# 上游 v1.2.2 可移植改动移植计划

仓库：`~/.pi/extension/my/penro-loop`，分支 `fix/core-reliability`，基线 `df8f5ae`。
上游：`~/.pi/extension/penro-loop`，`v1.2.1..main`（`65164f4`，含 `v1.2.2`）。

## 1. 问题与共识

- 用户项目基于 `v1.2.1`（`29f9b7f`）分叉，自带存档原子性、hosted prepare/settle、read-targets 重写等改进。
- 上游 `v1.2.1..main` 共 18 条提交（10 条实质），与用户项目无相同基线补丁，全部需手工适配。
- 用户已授权"按推荐方案移植"。本次范围：移植 5 项（H1/H2/H3/M1/M2），不做 M3 Windows CI、Pi 模块拆分、文档/release chore。
- `paper-v1` 冻结约束：H1/H3 只改非法输入校验、错误文案与输入快照，不改变有效 `paper-v1` 轨迹；H2 中反斜杠归一化按上游 `75b57b0` 仅对 `preset !== 'paper-v1'` 生效；用户当前 `src/offload.ts` 尚未包含上游 `3d7320c` 引入的 `cmdPosix`/`rootPosix`，移植时需补入，但 `paper-v1` 必须保持 `regex.test(rawCmd) || rawCmd.includes(root + sep)` 的旧判定（对字符串 command 与原版等价）。实施后必须跑 `verify:paper` 确认冻结数值不变。

## 2. 方案思路

1. H2：`src/offload.ts` 取上游 `3d7320c` + `75b57b0` 在 `prepareOffload` 中的合并改动——补入 `cmdPosix`/`rootPosix`，非字符串 `command` 归一为 `''`，并把 `\`→`/` 归一化与 `rootPosix` 匹配限制在非 `paper-v1`；`offload` wrapper 不动。
2. H1：`src/tool.ts` 引入 `parsePenroContextArgs`（自有属性读取、`null`/`[]` 占位符容忍、`snapshotArray`/`snapshotChangeInputs`），schema 改为 nullable；`src/archive.ts` 引入内部 `normalizeChange` 做 change 归一化与细分错误；`integrations/pi.ts`、`integrations/dsh.ts` 改用 `parsePenroContextArgs` 取 payload。
3. H3：`src/tool.ts` 的 `snapshotChangeInputs` 在 `src/spi.ts` 的 `resolveReplacement` 入口对 `changes` 做一次冻结快照，后续 `prepareRanges`、`structuredClone`、`correction` 回执都用快照；适配器经 `parsePenroContextArgs` 已提前快照，`SNAPSHOTTED_CHANGES` 去重保证不重复快照/读取。单次 `replace`/`prepareReplace`/`prepareHosted` 调用内 getter 只读一次。
4. M1：`src/context-map.ts` 新增 `classifyNoticeKind`/`NoticeKind`（只看 notice 首行），替换 `integrations/pi.ts` 与 `integrations/dsh.ts` 的整段正则判断。
5. M2：`src/read-targets.ts` 的 `matchFull` 补 Windows 盘符/根路径大小写不敏感匹配，以及工作区 `.penro` alias 识别；保持现有外来 session 隔离。

保留不变：
- `tool.description` 文案（`tests/scenarios.test.ts` 断言 `Call alone` / `omit queries` / `omit changes` 与 token 上限 450）。
- `src/spi.ts` 公共导出签名与导出清单（`PenroLoop.replace`、`prepareReplace`、`commitPrepared`，以及 `src/managed.ts` 的 `prepareHosted` 等），不向 `src/index.ts`/`src/spi.ts` 增加公共导出。
- `src/tool.ts` 的 `validatePenroContextArgs` 继续导出，行为委托给 `parsePenroContextArgs`。
- `src/archive.ts` 的 `prepareRanges`/`commitRanges` 结构与用户自定义错误文案（`Overlapping or incomplete groups...`、`Latest user request is protected`）。
- `integrations/pi.ts` 与 `integrations/dsh.ts` 现有的 hosted prepare/settle 流程与用户自定义提示语。
- `src/offload.ts` 在 `paper-v1` 下的原判定基线。
- `src/read-targets.ts` 的 shell 解析与 `tests/latest.test.ts:413-419` 的外来 session 隔离断言。

## 3. 逐项改动

### 3.1 `src/offload.ts`（H2，上游 `3d7320c` + `75b57b0`）
- 用户当前 `prepareOffload` 只有 `regex.test(command) || command.includes(root + sep)`，没有上游的 `cmdPosix`/`rootPosix`；移植时同时补入：
  - `const rawCmd = typeof command === 'string' ? command : '';`
  - `const cmdForMatch = engine.preset === 'paper-v1' ? rawCmd : rawCmd.replaceAll('\\', '/');`
  - `const rootPosix = root.replaceAll('\\', '/').replace(/\/$/, '');`
- `archive` 判定改为：`regex.test(cmdForMatch) || (engine.preset !== 'paper-v1' && cmdForMatch.includes(rootPosix + '/')) || rawCmd.includes(root + sep)`。
- 效果：`paper-v1` 下对字符串 `command` 与旧判定完全一致（`rawCmd` 上做 regex 与 `root + sep` 检查）；非字符串 `command`（数字/`null`/数组）不再在 `.includes` 抛异常；`latest` 下 `type .penro\history.txt` 命中归一化后的归档正则而不再被 offload。
- `read` 路径分支与 `offload` wrapper 不变；`prepareOffload` 其余阈值/生成逻辑不变。

### 3.2 `src/tool.ts`（H1 + H3，上游 `53b7c63`/`c0d304c`/`4f0e197`）
- 新增 `nullable(inner, description?)` helper，返回 `{ anyOf: [inner, { type: 'null' }], ...(description ? { description } : {}) }`；`end_id`、`queries`、`changes`、`correction`、`override` 包装为 nullable，`description` 放在属性对象外层（不要塞进 `anyOf[0]`，也不改已有 `text` 的 `{ anyOf:[string,{type:'null'}], description }` 结构）。
- 去掉 `queries`/`changes` 的 `minItems: 1`（`null`/`[]` 占位符合法），保留 `queries.maxItems: 8`、`queries.items` 的 `minLength: 1`、`changes.items` 的 `required: ['start_id','text']` 与 `additionalProperties: false`；保持 schema JSON 中不出现 `oneOf`/`const`/`not`。
- 文案与 token：`tool.description` 一字不改；`text` 描述保持 `'Concise plain-text summary, or null to delete the range.'`（`tests/pi.test.ts` 精确断言）；`action`/`start_id`/`end_id` 保留现有描述；`correction`/`override` 采用上游精简描述 `Omit unless experimental preset. Append a factual correction to one summary at the tail.` / `Omit unless experimental preset. Permit a non-shrinking in-place summary rewrite.`；`queries`/`changes` 采用 `For action="find" only. Omit this field when action="replace".` / `For action="replace" only. Omit this field when action="find".`。按此组合实测约 399 tokens；若沿用旧的长 queries/changes 描述直接包 nullable 会达到约 453t，触发 450 上限，实施后以 `tests/scenarios.test.ts` 实测 ≤ 450 为准。
- 新增 `isRecord`、`own`（`Object.getOwnPropertyDescriptor` 读取自有属性，getter 只读一次，不读原型）、`isEmptyDirectionalField`、`snapshotArray`（按 own 索引读取并冻结）、`export function snapshotChangeInputs(changes)`（冻结自有属性快照；未知字段只保留键名、不触发 getter；重复对象引用用 `Map` 去重；元素与数组冻结；结果加入 `WeakSet` 避免重复快照）。
- 新增 `export type ParsedPenroContextArgs` 与 `export function parsePenroContextArgs(args: unknown)`：
  - 拒绝非对象（含 `null`/数组）与未知顶层字段（错误文案保持现有：`expected an object with action...`、`unexpected field(s)...`）；
  - `action` 只认 `find`/`replace`；
  - 方向字段：`extra` 为空（`undefined|null|[]`）则忽略；`extra` 非空且 `needed` 为空报 `Invalid penro_context arguments: action="..." requires "needed", not "extra".`；两者都非空报 `Invalid penro_context arguments: omit "extra" when action is "..." (pass only action and needed).`；
  - `find` 返回冻结的 `queries` 快照（仅当数组且长度 ≤ 8 时 `snapshotArray`，否则原值）；`replace` 返回 `snapshotChangeInputs(changes)`；返回值整体 `Object.freeze`；
  - 保留用户既有 `replace` 且 `changes` 为空/非数组时提前抛 `No selected changes`，放在方向字段冲突检查之后（`{action:'replace',queries:['x'],changes:[]}` 仍报 `requires "changes", not "queries"`；`{action:'replace'}` 仍报 `No selected changes`）。
- 保留 `export function validatePenroContextArgs(args)` 委托 `parsePenroContextArgs(args).action`。

### 3.3 `src/archive.ts`（H1，上游 `53b7c63`/`c0d304c`）
- 新增 `BASE_CHANGE_FIELDS`、`EXPERIMENTAL_CHANGE_FIELDS`、`CHANGE_ID_RE = /^[rx]\d{6,}$/`、`isRecord`、`own`（用 `Object.getOwnPropertyDescriptor` 读取自有属性，getter 单次、不读原型；与 `tool.ts` 一致）、`formatGot`、内部 `NormalizedChange` 与 `normalizeChange(change, preset)`（不新增公共导出；测试通过 `PenroLoop.replace` 覆盖）：
  - 非对象：`Invalid change: expected an object with start_id and text (got ...).`；
  - 未知字段：`Invalid change: unknown field(s) ... (allowed: ...).`（`allowed` 在 experimental 下含 `correction, override`，其他 preset 仅 `start_id, end_id, text`）；
  - `correction`/`override`：`undefined`/`null`/`false` 视为未设置；非布尔报 `Invalid change: expected boolean "<field>" (got ...).`；仅 `true` 在非 `experimental` 下报 `Invalid change: "<field>: true" requires the experimental preset (active preset: "<preset>"). Omit "<field>" to perform a standard replace.`；
  - `start_id`/`end_id` 非法 ID 分别报 `Invalid change: start_id must be ...` / `Invalid change: end_id must be ...`；`end_id` 为 `undefined`/`null` 时回落 `start_id`；
  - `text` 校验保留 `Supply nonempty plain summary text or null`；返回归一化结果（`correction`/`override` 为 `true | undefined`）。
- `prepareRanges` 中 `changes.map` 改为 `const change = normalizeChange(raw, preset)` 并后续全部读取归一化后的 `change.start_id/end_id/text/correction/override`（不得再读原始 change），删除原字段白名单/experimental 预检/`Expected boolean` 分支；保留 `No selected changes`、`selectRange`、`seen` 重叠、`latest` 保护（保留自定义文案 `Overlapping or incomplete groups...`、`Latest user request is protected`）、`correction`/`override` 单摘要校验与 `Choose one correction mode...`、`Append one correction at a time`、`prepareCorrection` 分支、`paper-v1` measure 分支、历史投影校验与 artifacts 逻辑；`base.end_id` 使用归一化后的字符串。
- 依赖：`src/spi.ts` 调用 `snapshotChangeInputs` 后再调用 `prepareRanges`；`archive.ts` 不反向依赖 `tool.ts`，避免循环。

### 3.4 `src/spi.ts`（H3，上游 `4f0e197`）
- 新增 `import { snapshotChangeInputs } from './tool.ts';`（`tool.ts` 不依赖 `spi.ts`/`archive.ts`，无循环）。
- `resolveReplacement` 开头 `const snapshot = snapshotChangeInputs(changes) as Replacement[];`；后续 `prepareRanges(..., snapshot, ...)`，返回 `changes: structuredClone(snapshot)`，`commitPrepared` 的 correction 回执继续使用 `pending.changes[0]`（由此来自快照克隆）。
- 不改 `replace`/`prepareReplace`/`commitPrepared`（以及 `src/managed.ts` 的 `prepareHosted`）公共签名与语义；单次调用内 getter 只读一次（对同一原始数组的跨调用不缓存；经 `parsePenroContextArgs` 传入的冻结数组由 `SNAPSHOTTED_CHANGES` 命中直接复用）。
- `prepareHosted` 经 `resolveReplacement` 快照后，`HostedIntent.changes` 仍来自 `prepared.plan.prepared`（`Edit[]`），不额外读取原始输入 changes。

### 3.5 `integrations/pi.ts`、`integrations/dsh.ts`（H1 + H3，上游 `c0d304c`）
- 两个文件把 `import { tool, validatePenroContextArgs }` 改为 `import { parsePenroContextArgs, tool }`（保留 `tool`；为通过 strict typecheck，需要时从 `../src/spi.ts` 导入 `type Replacement`）。
- Pi `execute`（约 line 1262）：`const parsed = parsePenroContextArgs(args);`；find 分支用 `parsed.queries as string[]`（替换 `args.queries`）；replace 分支用 `parsed.changes as Replacement[]` 调 `core.prepareHosted(...)`（替换 `args.changes`）。`replaceCall(..., args)` 仍传原始 `args`（host 调用身份校验），不要改成冻结快照。
- DSH `execute`（约 line 1501）：`const parsed = parsePenroContextArgs(args);`，删除 `const input = args as Host;` 与 `validatePenroContextArgs`；`const actionName = parsed.action;`（或直接用 `parsed.action`）；`writer = execution(state, exec, 'penro_context', parsed.action !== 'find')`；find 分支用 `state.core.find(parsed.queries as string[])`；replace 分支用 `prepareHosted(parsed.changes as Replacement[], {...})`。注意用户项目 DSH 当前**没有** `isCorrection` 逻辑（计划原稿误把上游非 hosted 分支的 `isCorrection` 写进来，需删除；不要新增），保留现有 hosted prepare/settle、writer、publish 与用户自定义提示语。
- 保留 `replaceCall`、`execution`、`writer` 等现有逻辑与提示语；`execution` 中 `same(safeParseJson(writer.call.data.arguments), exec.arguments)` 仍按原始 `exec.arguments` 校验。

### 3.6 `src/context-map.ts`、`integrations/pi.ts`、`integrations/dsh.ts`（M1，上游 `e8af241`）
- `src/context-map.ts` 末尾新增 `export type NoticeKind = '' | 'notice' | 'urgent'` 与 `export function classifyNoticeKind(text?: string): NoticeKind`：`!text` 返回 `''`；`text.replace(/^<penro_notice>\s*/, '').split('\n', 1)[0] ?? ''` 后仅首行 `/^Context space is low\b/i` 返回 `'urgent'`，否则 `'notice'`（不再匹配整段文本里的 `urgent` 词或历史摘要/映射摘录）。
- Pi：import `classifyNoticeKind`（可用 `NoticeKind` 标注 `let noticeKind` 变量）；`context` hook 中 `noticeKind = classifyNoticeKind(transient);`（替换 `/\burgent\b/i.test(transient)`）。
- DSH：删除 `isUrgentNoticeText` 函数；`SessionState.noticeKind` 类型改为 `NoticeKind`（import `classifyNoticeKind, type NoticeKind`）；`pre-step` 中 `const kind = classifyNoticeKind(transient);` 替换原 `isUrgentNoticeText` 判断。注意 `transient` 为 `issue` 诊断字符串时也走同一首行判定，仅首行 `Context space is low` 才为 `urgent`。
- 补充回归测试：`classifyNoticeKind(undefined)===''`、首行 `Context space is low` -> `urgent`、`<penro_notice>` 包裹的普通 notice 且后续 map 行含 `urgent` 词 -> `notice`；Pi/DSH 状态里的 `noticeKind` 对上述普通 notice 保持 `notice`（不误触发 urgent/升级）。

### 3.7 `src/read-targets.ts`（M2，上游 `3d7320c` 部分）
- `matchFull` 内：
  - 新增 `const winRoot = Boolean(normRoot && (/^[A-Za-z]:\//.test(normRoot) || normRoot.startsWith('//')));` 与 `const normRootLower = normRoot?.toLowerCase();`。
  - 初始包含判断在 `winRoot` 下用 `token.toLowerCase().includes(normRootLower!)`，非 Windows 保持 `token.includes(normRoot)`；`rewritten` 在 `winRoot` 下用 `full.toLowerCase().startsWith(normRootLower! + '/')`，否则 `full.startsWith(normRoot + '/')`，命中后仍用原长度 `full.slice(normRoot.length + 1)` 切片为 `.penro/...`。
  - 绝对路径分支（`full.startsWith('/') || /^[A-Za-z]:\//.test(full) || full.startsWith('//')`）中，在 `if (token.includes('/.penro/') || token.includes('/tool-out/')) return undefined;` 之前插入工作区别名判定：`const alias = full.match(/(?:^|\/)\.penro\/(history\.txt|catalog(?:\/.*)?)$/); if (alias) return alias[1];`。带中间 session 段（如 `C:/other/.penro/two/history.txt`、`C:/other/.penro/two/catalog/a.md`）不匹配该 alias，仍走原拒绝逻辑；`/other-session/tool-out/t01.txt` 仍被拒绝。
  - 保持现有相对 `.penro/history.txt` 与 `.penro/<ownSession>/...` 逻辑、`ownSession` tool-out 识别与外来说明；不改 shell tokenizer/consume 逻辑。
- `looksLikeSinglePath` 的 `normRoot` 包含判断在 `winRoot` 下也改为 `text.toLowerCase().includes(normRootLower!)`（大小写不敏感）。

## 4. 测试与脚本适配

- `tests/pi.test.ts`：
  - Schema 断言（约 line 216/297）：把 `properties.changes.items.properties.text` 更新为 `properties.changes.anyOf[0].items.properties.text`，保持精确 deepEqual（含 `description: 'Concise plain-text summary, or null to delete the range.'`）；把 `registered.properties.changes.items` 更新为 `registered.properties.changes.anyOf[0].items`，把 `item.properties[field].type` 改为断言 `item.properties[field].anyOf` 为 `[{type:'boolean'},{type:'null'}]` 且 `!item.required.includes(field)`；保留 `doesNotMatch /"(oneOf|const|not)":/` 与 `action.description` 存在断言。
  - 参数错误表：保留 `{action:'replace'}` 的 `/No selected changes/`；把 `{action:'find',queries:['x'],changes:[]}` 从拒绝表移出（占位符应成功，用独立用例断言返回 `context_lookup` 且输入对象未被修改）；把 `{action:'replace',queries:['x'],changes:[]}` 的断言改为 `/requires "changes", not "queries"/`；可补充 `{action:'find',queries:['x'],changes:[{start_id:'r000001',text:'s'}]}` -> `/omit "changes" when action is "find"/` 与 `{action:'replace',queries:['x'],changes:[{start_id:'r000001',text:'s'}]}` -> `/omit "queries" when action is "replace"/`。
  - 新增合法占位符接受用例（find `changes:null|[]`；replace `queries:null|[]` 且 change 带 `end_id:null, correction:false, override:false`）；Pi hosted replace 用例必须让已持久化 assistant toolCall 的 `arguments` 与 execute 入参含相同的占位符字段（`replaceCall` 用 `isDeepStrictEqual(bound,args)` 比对），并使用普通冻结对象；继承属性不泄漏用例（`Object.create({queries:...})` 等）放在 execute/parse 层。
  - getter 单次读取用例放在 `tests/archive.test.ts` 的 `PenroLoop.replace` 层与 `parsePenroContextArgs` 单测；不要在 Pi/DSH `execute` 上用带 getter 的嵌套 change 断言总读取次数（`replaceCall` 的 `isDeepStrictEqual` 与 DSH `execution` 的 `same` 会因 host 调用校验再次读取 getter）。
  - `modern ? /Invalid range/ : /cannot verify.../` 中仅 modern 分支改为 `/requires the experimental preset/`，非 modern 保留 `/cannot verify a final tool result/`。
- `tests/dsh.test.ts`：
  - 现有约 line 1044 混淆参数用例改为：`{action:'replace',queries:['old'],changes:[]}` -> `/action="replace" requires "changes", not "queries"/`；`{action:'find',queries:['old'],changes:[{start_id:'r000001',text:'x'}]}` -> `/omit "changes" when action is "find"/`；`{action:'replace',queries:['old'],changes:[{start_id:'r000001',text:'x'}]}` -> `/omit "queries" when action is "replace"/`；补充 `{action:'find',changes:[{start_id:'r000001',text:'x'}]}` -> `/action="find" requires "queries", not "changes"/`；保留 `extra:true` 未知字段断言。
  - 新增 DSH 占位符接受用例（`find` 带 `changes:null|[]` 成功返回 `context_lookup`；`replace` 带 `queries:null|[]` 与 `end_id:null/correction:false/override:false` 走现有 hosted 生命周期成功；host 调用校验要求 `exec.arguments` 与存储 call `arguments` 一致）；新增继承属性不泄漏用例（原型上的 `action`/`queries`/`changes` 不被读取）。
  - 新增 `noticeKind` 分类回归：普通 notice 的历史摘录/映射中出现 `urgent` 词时状态仍为 `notice`，仅首行 `Context space is low` 为 `urgent`（可复用现有 `iso-urgent`/普通 notice 场景）。
- `tests/latest.test.ts`：
  - 约 line 146 `/Invalid range/` 改为 `/requires the experimental preset/`。
  - 新增 H2 用例：非字符串 `command`（数字/`null`/数组，用类型断言构造）调用 `maybeOffloadToolOutput`/`prepareOffload` 不抛异常；同一大文本下 `latest` 的 `type .penro\history.txt` 返回 `undefined`（不 offload），`paper-v1` 保持原行为（返回预览），并用 `echo ok` 对照确认阈值正常触发。
  - 新增 M2 用例：Windows 盘符根大小写不同、工作区别名 `/repo/.penro/history.txt`、`C:\Work Files\.penro\own\...`；负例必须带 root 参数（`/other-session/tool-out/t01.txt`、`C:\other\tool-out\t01.txt`、`C:\other\.penro\two\history.txt`、`C:/other/.penro/two/catalog/a.md` 均返回 `[]`）；保留 existing lines 413-419 的外来 session 隔离与 `.penro\history.txt` 断言。
  - 新增 `classifyNoticeKind` 单测（或放 `tests/pi-session.test.ts`/`tests/archive.test.ts`）：空/undefined、首行 urgent、普通 notice 后文含 `urgent` 词返回 `notice`、`<penro_notice>` 前缀处理。
- `tests/archive.test.ts`：新增通过 `PenroLoop.replace` 覆盖 `normalizeChange` 的占位符/false/null/未知字段/非法 ID/非布尔错误文案/experimental 要求，以及 H3 冻结输入用例：getter `start_id`/`correction` 各读一次、未知字段 getter 不被调用、继承属性不泄漏、重复引用同一 change 去重、getter 删除兄弟 own key 不暴露原型 `end_id`；同时补充 JSON Schema 严格占位符接受与非法形状拒绝测试（可用上游 `matchesJsonSchema` 逻辑，覆盖 `changes:null|[]`、`queries:null|[]`、`end_id:null`、flags false/null、非法 `queries:['']`/9 项、未知字段、缺 text）。
- `scripts/verify_latest_vs_paper.ts`：约 line 117 `/Invalid range/` -> `/requires the experimental preset/`（与上游 `53b7c63` 一致）。
- `tests/scenarios.test.ts`：保持断言不变（用例中 `needed` 非空，仍报 `omit "queries"`/`omit changes`）；实施 schema 后确认 Scenario 1 `toolTokens <= 450` 仍通过。
- `tests/pi-session.test.ts`：仅当新增 classify 单测放此处时同步更新导入；不改既有行为断言。

## 5. 涉及文件与依赖链

- `src/spi.ts` → `src/tool.ts`（`snapshotChangeInputs`）；`src/tool.ts` 不依赖 `spi.ts`/`archive.ts`，无循环。
- `src/spi.ts` → `src/archive.ts`（`prepareRanges`/`commitRanges`；`normalizeChange` 在 archive 内部）。
- `src/tool.ts` → `integrations/pi.ts`、`integrations/dsh.ts`（`parsePenroContextArgs`）。
- `src/context-map.ts` → `integrations/pi.ts`、`integrations/dsh.ts`（`classifyNoticeKind`/`NoticeKind`）；`src/policy.ts` 现有 re-export 可不变。
- `src/offload.ts` → `src/spi.ts`（`maybeOffloadToolOutput`）、`src/managed.ts`（`prepareToolPreview` 经 `prepareOffload`）。
- `src/read-targets.ts` → `src/engine.ts`（read 统计/notice）→ `src/spi.ts`/`integrations/*`；不是 `src/runtime.ts` 直接依赖。
- 测试与脚本：`tests/pi.test.ts`、`tests/dsh.test.ts`、`tests/archive.test.ts`、`tests/latest.test.ts`、`tests/scenarios.test.ts`（不改）、`tests/pi-session.test.ts`（如加单测）；`scripts/verify_latest_vs_paper.ts`。

## 6. 可观察的完成标准

1. `parsePenroContextArgs({action:'find', queries:['x'], changes:null})` 与 `...changes:[]` 返回 `action:'find'` 且返回对象冻结、输入对象未被修改；`parsePenroContextArgs({action:'replace', queries:null|[], changes:[{start_id:'r000001', end_id:null, text:'s', correction:false, override:false}]})` 返回 `action:'replace'` 且不修改输入；`{action:'replace', changes:[]}` 仍抛 `No selected changes`；`{action:'replace', queries:['x'], changes:[]}` 抛 `requires "changes", not "queries"`。
2. 单次 `PenroLoop.replace` 调用内，change 的 `start_id`/`text`/`correction` getter 各最多读取一次；未知字段 getter 不被调用；原型链上的 `start_id`/`end_id`/`correction` 不被读取；`resolveReplacement` 返回的 `changes` 来自冻结快照（`correction` 回执使用快照 `start_id`）。
3. `prepareOffload`/`maybeOffloadToolOutput` 对 `command` 为数字/`null`/数组不抛异常；`latest` 下大文本 `type .penro\history.txt` 返回 `undefined`（不被 offload），`paper-v1` 下保持原行为（返回预览），`echo ok` 对照仍可 offload。
4. `classifyNoticeKind(undefined)===''`；`classifyNoticeKind('<penro_notice>\nContext space is low ...')==='urgent'`；普通 notice（后文 map 行含 `urgent` 词）返回 `'notice'`；Pi/DSH 状态对普通 notice 的 `noticeKind` 为 `'notice'`。
5. `readTargets('bash', JSON.stringify({command:'cat "c:/work files/.penro/own/history.txt"'}), 'C:\\Work Files\\.penro\\own')` 返回 `['history.txt']`；`readTargets('read', JSON.stringify({path:'/repo/.penro/history.txt'}), '/opt/agent/penro-loop/sess-1')` 返回 `['history.txt']`；带 root `'/repo/.penro/own'` / `'C:\\Work Files\\.penro\\own'` 时 `/other-session/tool-out/t01.txt`、`C:\other\tool-out\t01.txt`、`C:\other\.penro\two\history.txt`、`C:/other/.penro/two/catalog/a.md` 均返回 `[]`；现有 `tests/latest.test.ts:413-419` 全部通过。
6. `npm run verify:all` 退出码 0；Scenario 1 `toolTokens <= 450`（当前目标约 399t）；`verify:paper` 输出与移植前基线逐行一致；`python3 scripts/security_audit.py` 0 hits（本计划文件本身也不能出现本机 home 绝对路径，已改为 `~`）。

## 7. 验证方法

- 移植前运行 `npm run verify:paper > /tmp/penro-paper-before.txt`（并记录 `git rev-parse HEAD` 为 `df8f5ae`）；移植后运行同样命令输出到 `/tmp/penro-paper-after.txt`，`diff -u /tmp/penro-paper-before.txt /tmp/penro-paper-after.txt` 必须为空，完成后删除两个临时文件。
- 逐模块实施后先跑 `npm run typecheck`（注意 `noUnusedLocals`：移除 `validatePenroContextArgs` 导入、补 `type Replacement` 导入），再运行 `node --test tests/archive.test.ts tests/pi.test.ts tests/dsh.test.ts tests/latest.test.ts tests/scenarios.test.ts`（若新增 `tests/pi-session.test.ts` 用例则一并加入）。
- 全量：`npm run verify:all`（内含 `build`、`typecheck`、`test`、`verify:paper`、`verify:latest`、`node examples/custom-agent-loop.ts`、`python3 scripts/security_audit.py` 必须 0 hits）；同时确认 `tests/scenarios.test.ts` 的 Scenario 1 token 输出。
- 全量前保证 `.docs/plan/...` 中不残留本机 home 绝对路径（`security_audit.py` 会扫描未跟踪文件；原始计划第 3/4 行路径曾产生 2 个 identity hit，已改 `~`），并删除 `/tmp` 下临时基线文件。

## 8. 风险与回滚

- 风险 1：schema nullable 化后 token 超 450。实测直接把旧长 `queries`/`changes` 描述包进 nullable 会得到约 453t；按 3.2 的具体文案（`queries`/`changes` 用上游精简描述、`correction`/`override` 用 `Omit unless experimental preset...`、`text` 保持精确描述、`tool.description` 不动）约 399t；任何再增描述都要以 `tests/scenarios.test.ts` Scenario 1 实测 ≤450 为准。
- 风险 2：`normalizeChange` 错误文案变化会影响现有断言：`tests/pi.test.ts` modern 分支、`tests/latest.test.ts:146`、`scripts/verify_latest_vs_paper.ts:117` 需同步改为 `/requires the experimental preset/`；用户自定义 `Overlapping or incomplete groups...` 与 `Latest user request is protected` 必须保留；`base: { start_id, end_id }` 的 `end_id` 为归一化字符串，`correction`/`override` 为 `true|undefined` 结构。
- 风险 3：Pi `replaceCall` 用 `isDeepStrictEqual(bound, args)`、DSH `execution` 用 `same(JSON.parse(call.arguments), exec.arguments)` 校验当前 host 调用身份，快照不修改外部 `args`，不要把冻结快照传给这两个校验；带 getter 的 adapters execute 测试会因这两个 host 校验再次读取 getter，因此 getter 次数断言只放在 SPI/`parsePenroContextArgs` 层；Pi/DSH 占位符 hosted 用例必须让已存储 call `arguments` 与 execute 入参保持相同占位符字段。
- 风险 4：`paper-v1` 行为漂移。用户当前 `src/offload.ts` 尚无 `cmdPosix`/`rootPosix`；H2 必须保持 `paper-v1` 下 `regex.test(rawCmd) || rawCmd.includes(root + sep)` 与旧版等价，仅非 `paper-v1` 使用 `cmdForMatch` 与 `rootPosix` 判断；`verify:paper` 任一数值变化即回退该项并报告。
- 风险 5：`security_audit.py` 扫描工作区（含未跟踪的 `.docs/plan`）；计划/回复/临时文件不得写入本机 home 绝对路径或类似敏感模式，否则 L8 的 0 hits 会被计划文件自身破坏。
- 回滚：各模块改动独立，按文件 `git checkout -- <file>` 回退，不涉及数据格式/存档迁移；不要回退 `.docs/plan` 文件本身。

## 9. 实施账本

- [x] L1 记录移植前 `npm run verify:paper` 输出基线（可验证：保存到 `/tmp/penro-paper-before.txt`，记录 `git rev-parse HEAD`；最终与移植后输出 `diff -u` 为空，结束后删除临时文件）。
- [x] L2 `src/offload.ts` 完成 H2（可验证：标准 3：非字符串 command 不抛异常、latest/paper-v1 反斜杠行为与 `echo ok` 对照通过；对应新增测试通过）。
- [x] L3 `src/tool.ts` + `src/archive.ts` + `src/spi.ts` 完成 H1/H3（可验证：标准 1、2 通过；`tests/archive.test.ts` 新增 schema/normalize/getter 用例通过；`npm run typecheck` 通过）。
- [x] L4 `src/context-map.ts` 完成 M1 核心与单测（可验证：标准 4；`classifyNoticeKind` 单测通过）。
- [x] L5 `integrations/pi.ts` + `integrations/dsh.ts` 完成 H1/H3/M1 接线（可验证：标准 1、4；Pi/DSH 占位符、继承属性、noticeKind 回归测试通过；保留 hosted 流程与自定义提示语）。
- [x] L6 `src/read-targets.ts` 完成 M2（可验证：标准 5 全部输入输出断言及现有 `tests/latest.test.ts` 外来 session 隔离断言通过）。
- [x] L7 测试/脚本断言更新并补回归用例（可验证：`tests/pi.test.ts`、`tests/dsh.test.ts`、`tests/latest.test.ts`、`tests/archive.test.ts`、`scripts/verify_latest_vs_paper.ts` 全部按第 4 节改完，`tests/scenarios.test.ts` 不改且通过；`node --test` 上述 5 个测试文件退出码 0）。
- [x] L8 全量 `npm run verify:all` 通过（可验证：退出码 0，`security_audit.py` 输出 0 hits，Scenario 1 token ≤ 450）。
- [x] L9 对比 `verify:paper` 前后输出一致（可验证：L1 基线文件与移植后输出 `diff -u` 无差异，随后删除临时文件）。
