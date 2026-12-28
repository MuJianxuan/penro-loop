# Penro Loop 核查问题修正计划

仓库：当前仓库根目录（`extension/penro-loop` 对应工作区），基线提交 `ae8dc4c`。工作区当前仅有未跟踪的 `.docs/` 过程文档。

## 1. 问题与共识

用户提供的审查结论已逐条对照 HEAD 源码核实。结论如下：

| 级别 | 问题 | 核实判定 | 关键位置 |
|---|---|---|---|
| BLOCKER | 部分写入的 fork 误报成功：增量中任意 adopt 行即视为事务耐久 | 属实 | `src/storage.ts` `writeEvents`、`seed`、`seedProjection` |
| BLOCKER | Host fork 绕过整批原子重放：逐条 `nodes:{}` + `edits:[edit]` 探测 | 属实（触发依赖 batch 成员与子分支不完全匹配） | `src/runtime.ts` `forkProjection` |
| BLOCKER | DSH 映射失败仍返回成功并丢编辑：提交后异常置 `mappedEdits=[]` 后返回 `replaced` | 属实 | `integrations/dsh.ts` `execute`、`flushPendingSurfaceCommit` |
| MAJOR | Pi 连续二次压缩同一摘要后刷新回退：`receiptActive` 只重放目标 edit，丢失依赖链 | 属实（已构造复现） | `src/runtime.ts` `receiptActive`、`sync` 就地升级 |
| MAJOR | `adoptNative` 在共享前缀原生压缩时误删兄弟分支摘要编辑 | 属实（已构造复现） | `src/runtime.ts` `adoptNative` |
| MAJOR | 历史重建回退未完成旧版本 | 属实（已构造复现） | `src/storage.ts` `nodeById`、`historyPoint` |
| MAJOR | 总结边界截断触发 strict 批次前缀校验失败 | 属实（已构造复现） | `src/history.ts` `readPoint` |
| MAJOR | `prepare` 预登记 version/fact 导致重启恢复状态污染 | 属实（崩溃窗口条件性） | `src/runtime.ts` `prepare`、`src/storage.ts` 恢复路径 |
| MAJOR | Pi `prepareHostRecords` 丢弃或沿用错误 system 消息 | 属实（已构造复现） | `integrations/pi.ts` `prepareHostRecords` |
| MAJOR | `readable.ts` 在 estimator 上下文外运行导致行号漂移 | 属实（已构造复现） | `src/spi.ts` `safeRefresh`、`forkFromHost`、`fork` |
| MAJOR | `buildForkState` / `receiptMeta` 暴露内部可变引用 | 属实（已构造复现） | `src/spi.ts`、`src/runtime.ts` |
| MAJOR | 多处热路径超线性复杂度退化 | 部分属实：`pushPreference`、`replayEdits` 批扫描与 native 判定、`validateReceipts`、`prepareHostRecords` DP 重复哈希、`adoptNative` 递归重复展开、`sync` 多次全量序列化属实；`buildForkState` 无仓库内调用方 | `src/runtime.ts`、`src/messages.ts`、`integrations/pi.ts` |
| MAJOR | `src/measure.ts` 替换分词器但缺少旧编码器差分回归；改动量与测试增量失衡 | 属实：`9cff6bd..HEAD` 24 文件 +3,848 行、测试新增 19 行；抽样 314 例与旧编码器 0 不一致，但无回归保护 | `src/measure.ts`、`tests/` |

约定：按项目规则不保留新增测试文件或测试用例；所有复现与对照用系统临时目录下的临时脚本完成，验证后删除。计划文档不写绝对路径。

## 2. 方案思路

按“先阻断项，再一致性和安全性，最后性能与验证”分三阶段，保持归档格式兼容和既有语义不变：

1. 持久化只在完整 payload 相等时成功；fork 走单次完整重放；DSH 在提交前完成纯准备与 surface 映射，提交后不再吞错。
2. 把 `prepare` 改为纯计算，新增原子 `commit+adopt` 事务；修复 receipt 依赖链、native 压制规则、历史事实解析与历史裁剪、Pi system 前缀。
3. 统一 estimator 上下文、深拷贝公开返回值；热点路径改为索引/预计算，保持算法结果逐项一致；用临时差分脚本验证分词器等价。

## 3. 如何改（逐项）

### 3.1 阻断项

1. `src/storage.ts` `writeEvents`
   - 删除“部分写入前缀包含任意 adopt 行即接受并截断到该行”的分支，不再依据 adopt 标记判断提交边界。
   - 仅当实际写入字节与完整 payload 完全相等时推进 `fileLength` 并 `apply(events)` 成功；否则若文件已有额外字节则截断回 `before` 并校验大小，截断/回滚失败置 poisoned，本来无额外字节或回滚成功则保持 `fileLength=before` 并抛出原错误，不 apply 任何事件。
   - 不改变正常 `transact` 一次性写入全部事件的边界。

2. `src/runtime.ts` `forkProjection` 与公开返回值
   - 去掉逐条 `currentIds({ ...state, nodes: {}, base: flow, edits: [edit] })` 探测；不再预先按 `editAllowed` 过滤 edits。
   - 以子分支 `base` 为 base、合并后的完整 `state.nodes + candidateNodes` 为 nodes、完整 `state.edits` 为 edits 调用一次 `replayEdits`；由结果取得 applied edits 与最终可见序列。返回的 `base` 仍为消息投影得到的原始 base（不是重放后的 flow），`edits` 为实际应用集合，使子状态重放得到同一可见序列；strict batch 成员、native skip 与 branch 过滤由 `replayEdits` 按父状态同语义判定。
   - 仅为最终应用的 edit 补齐 sources/replacement 节点闭包（合并新建候选节点，`finalNodes` 不含未引用节点）；返回值中的 `nodes`、`edits`、`receipts`、`receiptMeta`、`omittedCalls` 深拷贝，避免共享内部引用。
   - `PenroLoop.buildForkState` 返回 `structuredClone`；`Runtime.receiptMeta`、`Runtime.receipts` 与 `PenroLoop.receiptMeta` 返回克隆（`PenroLoop.receipts` 已是字符串浅表拷贝，保持）。

3. `integrations/dsh.ts` `execute` 与 `flushPendingSurfaceCommit`
   - 依赖 3.2.4 的纯准备接口：`execute` 先 `prepareReplace(input.changes, callId)` 得到纯预览（`changes` 含准确 sources/replacement/insertAfter 与预览 summary 节点），不再调用会直接提交的 `core.replace`；删除 `preflightRequestedChanges` 的原始 changes 重解析与 `@end` 下标逻辑。
   - 在提交前用 `before` 节点与 `buildSurfaceIndex` 对每个 prepared change 的 `sources` 调用 `mapSurfaceSpanForSources` 得到 spans，生成全部 PendingEdit（自消费 penro_context edit 的 sources 为尾节点，映射得到 `endSeq=-1`）；全部映射成功后调用 `commitPrepared(prepared)`，再用提交结果更新 nodeCounts、receipt、commit 并写入 `pendingCommit`。任一映射失败直接抛出，不提交、不写 pending、不更新 nodeCounts/引擎。
   - 删除提交后 `catch { mappedEdits = [] }` 的吞错路径；不新增外部 `end_id:'@end'` 支持（当前 `replaceRanges`/tool schema 只接受 `[rx]\d{6,}`，内部自消费 edit 由 runtime 生成）。
   - `flushPendingSurfaceCommit` 对 `pending.edits.length === 0` 不再追加成功回执：清理该 pending 并持久化，后续新流程不再产生空 edits。

### 3.2 状态与历史一致性

4. `prepare` 纯化与 `commit+adopt` 原子化（`src/storage.ts`、`src/runtime.ts`、`src/spi.ts`）
   - `Storage.commit(candidate, summaries, options: { adopt: true })`：在同一 `transact` 中按 version→adopt 顺序 stage，一次 `writeEvents` 写入并 apply；`fileLength` 仅在完整写入后推进，失败不 apply、不改变 `active/adoptSeq/lastVersion/adoptedVersions`；成功时 `adoptSeq` 取 adopt 事件序号，并按现有方式发布/修复 `active.json` 缓存。提供只读的下一个 commit 编号预测（基于 `lastVersion`，不写事件）。所有原 commit+activate 调用点（`Runtime.replace`、`appendCorrection`、`adoptNative`）改为单次 `{ adopt: true }` 提交，不再写第二个事务；`seed`/`seedProjection`/`seedSnapshot` 保持既有单事务写法；保留 `Storage.activate` 旧路径可用。
   - `Runtime.prepare` 改为纯计算：校验并构造 candidate（含 batch/scope/receipt/receiptMeta/omittedCalls）、预测 commit id、返回预览 `messages`（commit 字段与提交后 view 一致：仅摘要节点带预测 commit）与深拷贝 `changes`；不得调用 `storage.commit`/`remember` 或写 history.jsonl、active.json、catalog、history.txt，也不更新引擎状态。公开预览与内部 candidate 分离，调用方修改预览不影响提交。新增 `Runtime.commitPrepared(prepared)`：校验 prepared 预测 commit 等于 storage 当前下一编号且 parent/active 未变化（否则抛 stale 错误不写盘），以内部 candidate 单事务提交+adopt，更新 `this.state`（设置 `commit`、清理空 `nativeKeys`）并 `collectStorageIssue()`；`Runtime.replace` = `prepare` + `commitPrepared`。
   - `PenroLoop` 暴露窄接口 `prepareReplace(changes: Replacement[], callId)` 与 `commitPrepared(prepared)`（各自包在 `measured` 内；`replace` 复用同一实现）。`prepareReplace` 完成归档校验、选段、度量、构造待发布 catalog 产物与纯 runtime 预览，不写 history.jsonl/active.json/catalog、不更新 `compactionSavedTokens`/`engine`；`commitPrepared` 成功提交后写 catalog（冲突/失败清理本次新建文件）、更新内存 state、更新 `compactionSavedTokens`/`engine.compacted` 并 `safeRefresh`（experimental correction 分支保持不记 compaction 而仅 `safeRefresh`）；映射失败丢弃 prepared 不产生上述副作用。保留 `PenroLoop.replace` 返回 `{messages, commit, changes, receipt}` 形状及错误文本、commit 编号步骤。
   - 恢复路径防污染：`recoverLegacyBranches`、`historyPoint`/时间线解析、`versionAtNode` 只考虑已 adopt 版本（active 链与 `adoptedVersions`），忽略旧档案中未 adopt prepared version 的版本元数据；`nativeKeys` 只从已 adopt 版本与 live 事件派生，不从未 adopt 版本收集；仍在内存保留单调的 `lastVersion`/`maxSeenId` 以免复用已落盘 version id 冲突，不重写旧档案。正常读取既有档案保持兼容。
   - 保留对外可观察的 `commit` 编号序列、`receipt`/`receiptMeta` 内容与失败错误文本。

5. Pi 连续压缩与就地升级（`src/runtime.ts`）
   - `receiptActive(callId)`：不再只重放目标 orders 对应 edit；目标 orders 在 `state.edits` 缺项时返回 false，否则取到包含最后一个目标 edit 的数组前缀（保持 `state.edits` 原数组顺序，不按 order 排序），再补入与任一目标 edit 共享 `batch` 的全部成员（仍保持数组相对顺序），随后整批重放；在重放结果中校验所有目标 orders 已应用且 replacement 可见。目标 orders 仍只校验回执记录的 business orders，同批 selfConsume 等成员按原 batch 语义参与。保留 strict 分支归属判断与空 orders 直接为真语义。
   - `sync` 未完成节点就地升级候选：保持匹配条件（`complete === false`、消息严格前缀且更短），查找范围从仅 visibleIds 扩展，并按 visibleIds → state.base → 其余已存 state.nodes 的优先顺序（去重）查找；复用 id 并把新 group 写入 candidateNodes，不直接修改原 state.nodes 中的节点对象，确保被批次 edit 隐藏但仍被引用的旧 incomplete 节点可原地升级、不会生成新 id 导致批次源失配。

6. `adoptNative` 分支隔离（`src/runtime.ts`、`src/messages.ts`）
   - `replayEdits` 的 `skippedByNative` 规则扩展到无 replacement 的删除 edit：其 sources 与当前作用域内 active native edit 的 sources 相交时视为被 native 覆盖（保留 native 身份排除条件：非同一 edit、replacement 不同且 replacement 不在 `native.sources` 中）；非删除且节点带文本的既有跳过规则不变。strict 下 batch 继续以“任一成员 `completeInFlow` 不通过则整批不应用”的原子语义覆盖此规则；非 strict 保持逐条 partial-match，不新增 batch 原子化。
   - `adoptNative` 不再按 source 相交全局删除 `state.edits`；仅新增 native 摘要 edit（branch/boundary、scope、nativeKeys、dedupe 逻辑不变）并保留旧 edits，由 `replayEdits` 按作用域和 native skip 决定可见性。
   - 保持单分支既有原生压缩、去重 key、`resolveHostReplacement` 行为。

7. 历史读取与 Pi system 前缀（`src/storage.ts`、`src/history.ts`、`integrations/pi.ts`）
   - 存储侧记录每个 id 按事件序列的 `original` key 历史，给 `timeline` 的 version/live 条目关联序列号，并为会改变节点解析结果的 `original` 事件记录历史时刻，否则仅 live 的就地升级没有 version/live 事件可被找到。解析历史条目节点时按该时刻有效状态与 `snapshotState` 同一优先级：最近已 adopt 版本 `refs` 为底，其后（覆盖该时刻）的 `original` key 覆盖，不得用全表第一个 fact 兜底；无法解析的条目跳过而非退回旧事实。timeline 扫描与 `recoverLegacyBranches` 只使用已 adopt 版本，并优先用版本 `refs` 解析节点而非全表首个 fact。
   - `nodeById(id)` 在同 id 多 fact 时取最近一次 fact 事件写入的 fact；`historyPoint(id, expectedKey?)` 优先返回目标节点内容 key 与 expectedKey 一致的条目（确保 live-only 就地升级可命中升级后的 original 时刻），无匹配时保留原最早可见语义；`readPoint` 传入当前节点内容 key（去 commit 后与 storage fact key 同哈希）。
   - `readPoint` 截断 base 后，对非 insertAfter edit 过滤掉 `sources` 命中被 slice 移除的 base 后缀 id 的 edit（含批次中满足该条件的成员；插入型依赖过滤保持原样），保留 sources 全部来自保留 base 或此前保留 edit 的链式编辑；随后照旧重放并校验 `selectedIds === prefix`，无法隔离仍抛原错误。
   - `prepareHostRecords`：在 `snap.entries` 分支，当 `override` 存在时，`prefix` 取 `override` 开头连续 system 消息，`buildSlots` 不再从 `snap.entries` 收集/追加 system（仅跳过）；`includePrefix` 由 `override[0]?.role === 'system'` 决定。无 `override` 路径（含 same 分支由 `snap.entries` 收集前缀 system）与 fallback 路径行为不变。

### 3.3 稳定性、性能与验证

8. estimator 上下文统一（`src/spi.ts`）
   - `safeRefresh`、`syncInternal`、`forkFromHost`（含 `computeRecords`/`readable`/`catalog` 调用）、`fork`（含子实例 `refreshOrganization`）、`prepareReplace` 与 `commitPrepared` 均包在 `measured` 内，保证任意入口生成的 `history.txt` 都使用同一 `tokenEstimator`，不依赖调用方外层上下文。

9. 热点路径优化
   - `Runtime.sync`：`pushPreference` 使用 Set 去重 + 数组保序；节点消息指纹按节点对象缓存（WeakMap：raw key 与 canonical key），每轮只计算缺失项；无 state/meta/nativeKeys 变化时不再每次执行 `storage.publish` 的完整快照 + `currentIds` 重算：Storage 记录最近发布内容/状态，仅在 live/session 尚未建立或 `active.json` 缺失/与最近发布文本不一致时重建（首次 sync 仍需发布 live 事件），既有重开与缺失缓存自修复不受影响。
   - `replayEdits`：一次性构建 batch→members 映射与 activeNative source 索引（保留 native 身份/替换排除条件），移除循环内 `state.edits.filter` 与重复 `activeNative.some` 扫描；保持数组顺序、strict batch 原子校验、非 strict partial-match 与扩展后 skip 语义逐条等价。
   - `validateReceipts`：一次性遍历 messages 建立 callId→assistant toolCall 列表/toolResult 列表及 resultText 映射（保留每条 assistant 仅 1 个 toolCall、call/result 各唯一及名称、参数、状态、commit、文本校验）；`core.receipts` 只取一次。
   - `prepareHostRecords`：DP 前预计算 `ov` 与 `slots` 的 key 数组并复用于 DP 与回溯/贪心分支；DP 算法、tie-break 与 4,000,000 单元上限保持不变。
   - `adoptNative`：缓存每个 baseId 的 `slotOptions` 与展开后的 `sourceMessages`（最终 retained 校验复用完整 sourceMessages 缓存，含 system 项）；保持 DFS 顺序、首匹配、system 过滤、尾部排他检查与 memo 状态。

10. `src/measure.ts` 分词器差分验证
    - 不新增常驻测试文件。用系统临时目录内临时脚本以旧实现的确切路径（`js-tiktoken/lite` 的 `Tiktoken` + `ranks/o200k_base`，调用 `encode(text, [], [])`）对照 `estimateTextTokens`，样本覆盖空串、ASCII、CJK、emoji、JSON、长重复、超过 48 字节触发 large 路径、特殊 token 字面量、非法代理项与确定性随机字符串。
    - 若出现不一致，按旧编码结果修正 `src/measure.ts` 后重跑至 0 不一致；若 0 不一致则不修改生产实现。

## 4. 涉及文件

- `src/storage.ts`：3.1.1、3.2.4、3.2.7
- `src/runtime.ts`：3.1.2、3.2.4、3.2.5、3.2.6、3.3.9
- `src/messages.ts`：3.2.6、3.3.9
- `src/spi.ts`：3.1.2、3.2.4、3.3.8
- `src/history.ts`：3.2.7
- `src/archive.ts`：3.1.3、3.2.4（prepare/commit 拆分与日志产物后置）
- `src/measure.ts`：仅差分发现不一致时
- `integrations/dsh.ts`：3.1.3
- `integrations/pi.ts`：3.2.7、3.3.9
- `.docs/archive/20261228/记录.md`：实施归档（`.docs/` 可写时）

## 5. 依赖与调用链

- 3.2.4（纯 prepare + 原子 commit/adopt）是 3.1.3 的前置依赖；必须先完成，且 DSH `prepareReplace` 的 catalog/engine 副作用后置到 `commitPrepared`。
- 3.1.1 独立，无前置。
- 3.1.2 与 3.2.6 在 `replayEdits` 语义上相关但不互相阻塞；先改 fork 重放，再扩 native skip，改完分别回归。
- 3.2.5 的 `receiptActive` 重放依赖 `replayEdits` 现有 batch 语义；3.3.9 优化 `replayEdits` 后需重跑 3.2.5 复现场景。
- 3.2.7 的 `readPoint` 依赖 `historyPoint` 节点解析修复（含 original 历史时刻）；需同批验证。
- 3.3.8 覆盖 `PenroLoop` 及 `prepareReplace`/`commitPrepared` 入口；3.3.10 只读验证。

调用链要点：
`Pi context -> prepareHostRecords -> validateReceipts -> receiptActive -> replayEdits`
`DSH execute -> prepareReplace(pure, 无归档/目录/引擎写) -> mapSurfaceSpanForSources(prepared.changes) -> commitPrepared(version+adopt 单事务 + 后置 catalog/引擎) -> flushPendingSurfaceCommit`
`storage.transact -> writeEvents -> apply`
`runtime.forkProjection -> replayEdits`；`storage.seed/seedProjection -> transact -> writeEvents`
`spi.replace/prepareReplace/fork/forkFromHost -> measured -> refreshOrganization -> readable -> estimateTextTokens`

## 6. 可观察的完成标准

1. 部分写入不再出现“包含任何 adopt 行即成功”：短写/部分写入时 `seed`/`seedProjection` 抛错，日志截断回 `before`，重开 Storage 状态一致。
2. strict 批次 fork：子分支中 batch 成员要么全部应用要么全部不应用；不出现半批删除；native 跳过与原分支语义一致；外部修改 `buildForkState`/`receiptMeta`/`receipts` 返回值不影响 live state。
3. DSH 提交前映射失败时：`history.jsonl`/`active.json`/catalog 未写入、`core.replace` 未提交、无 `pendingCommit`、无成功回执、nodeCounts/引擎未更新；正常替换仍写入正确 span 并回执（自消费 edit 保持 `endSeq=-1`）；空 pending edits 不再发成功回执。
4. `prepare` 纯调用不产生任何 history 事件或文件；`replace`/`appendCorrection`/`adoptNative` 的 version 与 adopt 在同一持久化事务中并同步 `active.json`；stale prepared 被拒；重启后未 adopt 版本及其 nativeKeys 不影响恢复；旧档案可正常加载。
5. Pi 连续两次 replace 同一摘要链后，刷新/重启视图保持最新摘要，`receiptActive` 对两条回执均为真，不再整批回退；同批成员与数组前缀按原顺序重放。
6. 分支 B 在共享前缀有摘要编辑，分支 A 原生压缩后切回 B，B 摘要仍存在且可见；非 strict 与单分支既有行为不变。
7. 节点先 incomplete 后就地升级为 complete 后，即使没有新 version/live 事件，`at({through:id})`/`historyPoint` 也返回 complete 版本且旧历史仍可读；`nodeById` 取最新 fact；批次跨总结边界 `at({through:summaryId})` 不再抛隔离错误，链式编辑仍生效；`override` 新增/替换 system 时输出使用 `override` 的活 system。
8. 同 estimator 下 `sync -> 重开 -> replace` 及 `prepareReplace`/`commitPrepared` 直接路径生成的 `history.txt` 行号与 `body_lines` 不漂移。
9. 热点路径保持相同输出：临时构造大规模消息/编辑/回执/override 输入时耗时随规模近线性增长，且与修改前小规模结果逐项一致；无变化 sync 不重算 active.json 全量快照但缺失/不一致时仍修复。
10. 分词器差分临时脚本样本 0 不一致（或修正后 0 不一致）。
11. `npm run build`、`npm run typecheck`、`npm test` 通过（现有 80 pass / 0 fail）；`git status --short` 仅包含计划的源码修改与 `.docs/` 过程文档，无临时脚本/临时文件残留。

## 7. 要保留的现有行为

- 归档 `history.jsonl` 事件类型与字段格式不变；不新增 schema 字段（仅在内存维护 original 历史与 timeline 序列）；旧版本档案可恢复。
- `commit` 编号格式与递增规则、`active.json` 内容结构、`history.txt` 头部格式不变。
- strict/non-strict 重放差异（非 strict 保持 partial-match）、branch scope 语义、native 去重 key、receipt 认证不变量、`prepare` 既有错误文案保持。
- DSH/tool 对模型输入的 `end_id` 仍只接受 `[rx]\d{6,}`；内部自消费 edit 的 `@end` 语义与 `endSeq=-1` 保持。
- `docs`/脚本相关安全审计规则：不引入绝对路径、回环主机名、敏感凭据样式或临时文件后缀进仓库。

## 8. 验证方法

- 每个问题用系统临时目录下的独立临时脚本构造最小复现，先确认修改前失败/错误结果，修改后断言预期；覆盖第 6 节 1–10 条。
- 额外覆盖：DSH 映射失败时对比 history.jsonl/active.json/catalog 与引擎计数不变；旧档案含未 adopt version 时恢复不污染 nativeKeys/branch 恢复；仅 sync 就地升级后 `at({through})` 返回 complete；readPoint 同批截断与链式替换。
- 对 3.3.9 各热点做小规模与放大规模两组输入，对比修改前后输出完全一致并记录耗时量级。
- 全量 `npm run build && npm run typecheck && npm test`；必要时运行 `npm run verify:all`。
- 结束前删除全部临时脚本与临时目录，检查 `git status --short` 与 `.docs/` 记录。

## 9. 高风险与恢复

- 高风险：`prepare` 纯化与 `commit+adopt` 事务改变运行时写入顺序；若遗漏调用点会出现未提交/重复 adopt、active.json 缓存滞后或 catalog 文件泄漏。恢复：保留 `Storage.activate/adopt` 旧路径可用，按调用点逐一替换并临时验证 `replace`、`appendCorrection`、`adoptNative` 三条链路与 DSH 映射失败路径；出错时 `git diff` 定点回退对应文件。
- 高风险：`replayEdits` native skip 扩展与 `readPoint` 截断后缀过滤可能改变历史可见性。恢复：先写临时差分脚本对比修改前后既有场景输出；若出现回归，回退该条规则并缩小到仅覆盖兄弟分支与截断 base 的最小改动。
- 中风险：DSH 从提交后映射改为提交前映射，自消费 edit 的 `endSeq=-1` 与 activeCall 行为需保持一致；映射失败不能留下 catalog/引擎副作用。恢复：保留原有 `flushPendingSurfaceCommit` 的 span 校验，临时用现有 DSH 测试场景与自消费场景验证；异常时回退 `integrations/dsh.ts` 单文件。
- 中风险：历史存储增加 original key 历史与 timeline 历史时刻（含 original 事件）；只影响内存重建，不改归档格式。若解析异常，回退为按版本 refs + 当前最新 original 解析并保留 latest fact 选择，同时保留旧历史兼容。

## 10. 实施账本

- [x] 账本 1：`writeEvents` 删除 adopt 前缀接受分支，只有完整 payload 才 apply；模拟短写/部分写入抛错且文件回到 `before`、无事件 apply，正常整写成功。
- [x] 账本 2：`forkProjection` 用完整 state.edits 单次重放并保留原始 base + applied edits，返回值深拷贝；批量删除半批 fork 与 native skip 场景符合父语义，外部修改 `buildForkState`/`receiptMeta`/`receipts` 不污染 live state。
- [x] 账本 3：DSH 提交前通过 `prepareReplace` 完成纯准备与 prepared changes 的 span 映射；映射失败无 history.jsonl/active.json/catalog/pending/回执/引擎变化；自消费 edit 映射 `endSeq=-1`；空 edits flush 不发成功回执。
- [x] 账本 4：`prepare` 零写盘且预览 commit 字段/深拷贝正确；`commitPrepared` 校验 stale 后单事务写 version+adopt 并同步 active.json；三条提交链路均生效；恢复忽略未 adopt 版本及 nativeKeys，旧档案加载正常。
- [x] 账本 5：`receiptActive` 按数组前缀 + 同 batch 全成员重放且目标可见；`sync` 就地升级候选扩展；Pi 二次压缩后刷新/重启保持最新摘要，两条回执 active。
- [x] 账本 6：native skip 覆盖删除 edit 且 strict batch 整批语义保持，非 strict 不新增原子性；`adoptNative` 不再全局删兄弟编辑；共享前缀兄弟分支摘要保留，单分支行为不变。
- [x] 账本 7：历史节点按版本 refs / 序列时刻 original key 解析且匹配当前节点 key；live-only 升级节点 `historyPoint`/`at` 返回 complete；`nodeById` 取最新；批次截断边界 `at` 正常返回前缀且链式编辑不丢。
- [x] 账本 8：`prepareHostRecords` 在 override 各分支使用 override 的 system 前缀且 buildSlots 不再收集 system；新增与替换 system 均输出活 system，无 override/fallback 不变。
- [x] 账本 9：所有 refresh/projection 及 `prepareReplace`/`commitPrepared` 在 `measured` 内；重开+replace 后 `history.txt` 行号不漂移。
- [x] 账本 10：热点路径优化后与旧实现输出逐项一致，放大规模耗时近线性；无变化 sync 保留首次发布与缓存修复；现有测试全部通过。
- [x] 账本 11：临时分词器差分脚本使用旧实现确切路径样本 0 不一致（或修正后 0 不一致），脚本已删除。
- [x] 账本 12：构建、类型检查、全量测试通过；临时物清理完毕；`.docs/archive/20261228/记录.md` 已追加记录。
