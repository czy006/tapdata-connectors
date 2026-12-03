# Feature Specification: Paimon 快速停机与安全恢复

**Feature Branch**: `fix/paimon-stop-compaction`
**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Created**: 2026-12-02 | **Revised**: 2026-12-03
**Status**: 第一性原理审查修正已合入，待实现与运行验收
**Related**: [契约](contracts/connector-config-and-stop-contract.md) · [Plan](plan.md) · [技术依据](research.md) · [Data Model](data-model.md) · [Tasks](tasks.md) · [验收](quickstart.md)

## Objective

Tapdata 用户暂停写入 Paimon 的任务时，待执行的 Compaction 应立即取消，阻塞业务收口的运行中 Compaction 应能收到独立取消信号。停机在单一预算内返回，已确认的数据和位点保持一致，不产生全量静默丢数或追加表静默重复写。旧实例取得单表快照静止证明后（无论停机终态为成功或业务失败），用户均可立即恢复写入；删表（`DROP TABLE`）、`Catalog` 生命周期和本地 Spill 清理各自遵守经源码证明的资源退场条件，不因 Paimon 异步文件写丢失关闭事件而永久锁死删表或泄漏 `Catalog`。

## User Scenarios & Testing

### User Story 1 - 快速暂停并严格保护全量与增量重放边界（P1）

1. 正常暂停时停止接收新写入，完成可正常收口的业务批次和位点确认，随后取消剩余压缩，停机不再执行额外的最终压缩准备与提交（移除旧 `FinalAttempt` / `prepareCommit(true)` 停机等待）。
2. 停机时若发现写入、定时提交、`DRAIN` 或 DDL 刷盘正在等待 Compaction（如 `MergeTreeWriter.java:212-265` 或 `AppendOnlyWriter.java:221-225` 的强制压缩/止写阈值等待），取消可越过阻塞线程独立发出；故障停机（含宿主暂停先中断 `writeRecord` 在 `AbstractFileStoreScan.plan` 留下的粘滞故障）同样立即发出。已准入但在广播后才注册的上下文自动继承取消状态。
3. 主动暂停触发的受控取消打断业务 `prepareCommit(false)` 时，**仅当同时满足**“受影响表无未提交的 `INITIAL_SYNC` 全量缓冲行”且“同一未推进 `sourceLane` 内在当前未确认位点窗口已提交的表均具备重放幂等写入语义（主键 `DEDUPLICATE` 或采用确定性 `sequence.field` 且仅覆盖字段值的聚合/部分更新主键表）”，且无独立故障或未决外部提交/位点动作时，`onStop()` 才按 `SUCCESS_REPLAY_REQUIRED` 正常返回并告警，冻结未确认位点交由恢复重放；凡涉及未提交 `INITIAL_SYNC` 缓冲行、同源流非幂等表（`BUCKET_UNAWARE` 追加表或无确定顺序、含 `SUM` 等非幂等字段操作的 `AGGREGATE`/`PARTIAL_UPDATE`）部分提交、通用中断或真实存储/提交错误，一律保留 `FAILED` 失败状态，严禁伪装为安全重放。
   PDK 的位点回调没有持久化回执。回调返回后仍保留本次 Connector 实例观察到的同源已提交候选。可能被重放的目标表如接收过多个来源流，当前实现保守判为不可安全重放。
4. 单表 `dropTable`、`clearTable` 从 DDL 排空前建立截止时间和独立解阻能力。若刷盘被取消、业务结果未决或该 DDL 所需的安全条件未成立，本次 DDL 不执行。初始化与预检回滚同样立即取消压缩并完成受保护本地清理，不误锁表写入 owner。

### User Story 2 - 按表交出写入 owner，精确收敛异步输出、`DROP` 门禁与 Spill（P1）

1. 停机时表 A 的维护或关闭调用阻塞，健康表 B 仍可独立取得本表的快照静止证明并在 `onStop()` 返回前交出写入 owner（涵盖 `SUCCESS_*`、`FAILED` 与 `FAILED_RETAINED` 全部终态）；表 A 的 owner 保留。若表 A 因维护（而非结果未知的未决写提交）阻塞至超时后自然结束，后台取得完整快照静止证明后自动释放 A 的旧 owner token，原停机结果保持不变；若表 A 存在结果未知的未决写提交（`pendingCommits` 非空且未获正向提交确认），则保持保留不自动解锁，防止破坏提交身份单调性。
2. 旧实例已无法提交快照或执行过期维护，仅剩压缩、异步输出或本地收尾时，同表普通写入与元数据级 `clearTable` 可立即恢复，并使用独立 UUID Spill 租约。针对递归删表目录的 `DROP TABLE` 则受独立的物理表代次门禁保护：对于受连接器包装 `FileIO` 跟踪的表路径，在本地压缩线程与 `writerStrategy.close()` 退出、在途底层 `write/flush` 归零并由包装层封闭代关未决临时输出流后，即可晋升输出静默证明并撤销 `DROP` 门禁（即使原生 `AsyncPositionOutputStream` 因中断漏发 `EndEvent` 也不永久锁死删表或泄漏 `Catalog`）；仅在跨 scheme 外部路径或未受跟踪自定义 `FileIO` 等无法证明输出静默的场景下，将 `DROP` 门禁保留至旧进程退出。
3. 本地 Spill 在所有本地访问者（含前台写入、压缩 `MergeSorter`/`LookupLevels` 与 `GlobalIndexAssigner` RocksDB）实际退出后才按序关闭 Writer、`IOManager` 并核验 `ReleaseResult`。表 A 的阻塞关闭不得拖住有可用关闭槽位的表 B；槽位饱和时待办留在账本待容量恢复后推进；退役失败保留强引用与实际仍持有的 OS 锁。

### User Story 3 - 配置精简兼容及恢复后的 Paimon 原生读端语义（P1）

1. 新建连接默认停机预算 `stopTimeoutSeconds` 为 `60` 秒；显式设置的合法正整数（包括存量任务 JSON 中已持久化的 `180`）继续生效；连接、节点或表配置中的两个历史字段 `finalCompactionTimeoutSeconds` 与 `compactionCancelGraceSeconds` 静默忽略。
2. 暂停后批读立即可读取已确认写入形成的表快照。恢复写入或外部维护实际完成相关 Compaction 后，流式读端按表的 Paimon 原生 Changelog 模式消费（`LOOKUP` 补产对应变更，`FULL_COMPACTION` 产出两次全量压缩之间的净状态差异）。

## Functional Requirements

| ID | Requirement |
|---|---|
| FR-001 | 停止新写入后取消未完成的压缩。`PaimonCompactionExecutor` 封闭压缩提交、取消排队 `Future`、解开受控等待并向运行任务请求中断。任务停机、DDL 和构造/预检回滚使用相同取消约定。移除停机专用的 `FinalAttempt` / `prepareFinalCommit(true)` / `FINAL_COMMIT`；正常业务 `prepareCommit(false)` 保持 Paimon `1.3.2` 原生提交语义（`MergeTreeWriter.java:252-267`、`AppendOnlyWriter.java:221-225`）。 |
| FR-002 | 严格保护持久化位点与数据不丢不重。仅当满足：① 本次主动暂停发出的受控取消打断业务 `prepareCommit(false)`；② 受影响表无未提交的 `INITIAL_SYNC` 缓冲行（避免宿主 `HazelcastTargetPdkBaseNode.java:2114-2126` 已落库单表全量完成位点导致恢复跳过丢数）；③ 同一未确认 `sourceLane` 内已提交表的写入契约均为幂等主键模式（排除 `BUCKET_UNAWARE` 与无法证明幂等的聚合/部分更新表，包括无确定顺序或使用 `SUM` 等非幂等字段操作的表）；④ 无独立故障且无外部未决提交/位点调用时，允许返回 `SUCCESS_REPLAY_REQUIRED` 并输出重放告警，禁止推进受影响批次位点。其余中断或错误一律保留 `FAILED` 或 `FAILED_RETAINED`。 |
| FR-003 | 故障停机（含停机前已记录 `stickyWriteFailure`）或观察到受管业务线程在等待 Compaction `Future` 时，独立监督路径越过长锁向受管表发出受控取消，迟到注册的上下文在发布边界继承取消状态。任一表的慢操作不得阻止其他表收到取消，覆盖正常停机 `DRAIN`、前台写缓冲溢出与单表 DDL 排空。 |
| FR-004 | 受控取消按所属表、取消身份和完整异常图（`getCause()` 与 `getSuppressed()`）识别，兼容 Paimon `AsyncPositionOutputStream.java:131, 193, 210, 227` 的 `RuntimeException(InterruptedException)` 及 NIO `ClosedByInterruptException` 包装链；同时保留 `SocketTimeoutException`（虽继承 `InterruptedIOException` 但无取消授权与中断成因）、独立存储 `IOException`、未授权中断/拒绝及任意 `Error`。 |
| FR-005 | 单一 `stopTimeoutSeconds` 从首次 `onStop()`/`PaimonService.close()` 入口按单调时钟约束等待，默认 `60` 秒。并发关闭共享同一预算与唯一终态。单表 DDL 独立截止时间在首次排空（`flushTableLocked`）前建立，与服务停机重叠时取更早截止时间。截止点判定不得等待阻塞存储、日志或原生 `close()`。 |
| FR-006 | `spec.json` 仅保留 `stopTimeoutSeconds`（默认 `60`，移除两个旧字段及三语词条）；`PaimonConfig` 对连接、节点与 `tableConfig` 中的 `finalCompactionTimeoutSeconds` 和 `compactionCancelGraceSeconds`（含空值或旧非法值）静默剥离忽略；显式合法正整数 `stopTimeoutSeconds` 保持生效，表级同名项须与节点级一致。 |
| FR-007 | 逐表收口业务准入、在途动作、提交器和快照/分区维护（`TableCommitImpl.java:398-410`）。可能阻塞的原生 `committer.close()` 与本地 Writer/`IOManager` 关闭均在独立有界后台槽位执行，推进器只做非阻塞状态观测与公平派发，单表阻塞不得饿死其他健康表。 |
| FR-008 | 无论整次停机终态为 `SUCCESS_*`、`FAILED` 还是 `FAILED_RETAINED`，凡单表已取得 `snapshotProof == PROVEN`（旧写入/提交/位点/维护准入已封闭，在途相关动作已退出且无结果未知的 `pendingCommits`，提交器及维护已确认关闭），在按物理表与旧 token 发布所需的 `DROP` 门禁后，立即按原 owner token 释放写入 owner；在 `onStop()` 返回前已获证明的表必须在 `completed.countDown()` 之前完成释放。 |
| FR-009 | 截止点尚未取得 `snapshotProof` 的表继续持有原写入 owner。截止点后仅允许观察既有在途动作自然返回并执行必要的提交器关闭：若原在途动作为维护任务或明确正向完成的提交（**严禁在 `pendingCommits` 非空且提交异常退出即结果未知时晋升证明**，且禁止在宿主 `HazelcastPdkBaseNode.java:521-523` 重置 `pdkStateMap` 后再读写任务状态或重试未决写提交），取得同等 `snapshotProof` 后自动按原 token 释放写入 owner，原停机终态保持不变。 |
| FR-010 | 分别跟踪本地访问者、表路径异步输出与共享 `Catalog/FileIO` 访问者：① 本地访问者全部退出后依次关闭 Writer（含 `LookupLevels`/`GlobalIndexAssigner` RocksDB）与 `IOManager`，仅当 `PaimonSpillDirCleaner.releaseAfterClose` 返回 `ReleaseResult.complete() && failure() == null` 时注销强引用，否则保留句柄与实际仍持有的 OS 锁至进程退出；② 通过 `CatalogContext` 的 `preferIOLoader`（`CatalogContext.java:88-94`、`FileIO.java:461-472`、`CatalogFactory.java:97-103`）包裹受管仓库输出流，在本地压缩与 `writer.close()` 结束后封闭残余未关的压缩临时流、待在途 `write/flush` 归零后幂等代关底层流并清理临时文件以取得 `pathOutputProof = QUIESCENT`（化解 `AsyncPositionOutputStream.java:199-229` 漏入队 `EndEvent` 的泄漏）；③ 全部依赖者与受跟踪输出均静默后后台关闭共享 `Catalog`。 |
| FR-011 | 非阻塞 `[paimon-stop]` 诊断准确区分取消触发、运行任务退出、`SUCCESS_REPLAY_REQUIRED` 重放告警、真实错误、截止点阻塞原因、按表保留的写入 owner、超时后自动解锁、异步输出封闭代关/未覆盖保留及 `pendingChangelogTables`。终态只发布一次。 |
| FR-012 | 写入 owner 与破坏性 `DROP TABLE` 门禁均放入以纯 JDK 核心类型承载的 JVM 级进程共享表（避免跨 PDK 插件 `ClassLoader` 盲区与类加载器泄漏）。释放旧写入 owner 前先登记旧代次 `DROP` 门禁；任何 `dropTable`（无论是否有本地写上下文）必须在独占物理表权限内检查全部旧代次，仅当旧代次 `pathOutputProof == QUIESCENT` 后才撤销门禁并放行删表；`clearTable`（原生 `truncateTable` 提交新快照不删目录，`TableCommitImpl.java:174`）不因孤儿压缩门禁被误拦；门禁拒绝不污染健康写入上下文的粘滞故障状态。 |
| FR-013 | 保护已确认表快照；`LOOKUP`（`LookupMergeTreeCompactRewriter.java`）与 `FULL_COMPACTION`（`FullChangelogMergeFunctionWrapper.java:96-125`）表在暂停取消压缩后允许等待恢复写入触发的后续相关 Compaction 或外部维护补产 Changelog，按各自 Paimon `1.3.2` 原生语义验收，并在停机诊断输出 `pendingChangelogTables`。 |

## Scope and Boundaries

- **包含**：`connectors/paimon-plus-connector` 的停机控制、独立压缩取消、重放安全门禁、JVM 级跨连接器类加载器可见的写入 owner 与 `DROP` 双门禁、`CatalogContext` 受管输出流封闭代关、有界后台关闭与 Spill 退役校验、单超时配置收敛及配套测试/文档。
- **不包含**：修改 Tapdata Engine / PDK 框架代码、升级或通过 `src/main/overwrite` 覆盖 Paimon `1.3.2` 压缩/异步流内核类、强制终止 JVM 线程、扫描清理远端表目录历史孤儿文件、跨机器/跨 Engine 进程的分布式表锁。

## Success Criteria

| ID | Validation |
|---|---|
| SC-001 | 真实强制压缩（`commit.force-compact=true`）与 sorted-run 超阈值等待路径、写中断故障停机、迟到注册上下文与单表 DDL 排空均能触发独立取消；仅无 `INITIAL_SYNC` 缓冲且同源流幂等的受控暂停取消返回 `SUCCESS_REPLAY_REQUIRED`，含全量未提交缓冲或非幂等追加部分提交的场景 100% 返回 `FAILED` 不静默丢数或重复写。 |
| SC-002 | 从连接器入口严格按唯一 `stopTimeoutSeconds` 返回；虚拟时钟验证截止点与幂等重复关闭，真实时钟与 Engine 验证状态收敛。 |
| SC-003 | 多表慢提交器、慢维护与慢关闭下健康表独立交出写入 owner（含 `FAILED` 终态）；维护迟到完成可自动解锁，而未决异常提交（`pendingCommits` 结果未知）100% 保持锁止不破坏提交身份；同 JVM（含独立连接器 `ClassLoader`）下写入恢复与 `DROP` 双门禁均生效。 |
| SC-004 | 受管仓库路径即使触发 `AsyncPositionOutputStream` 漏发 `EndEvent`，在本地压缩退出且在途 `write/flush` 归零后底层输出流仍被封闭代关，`DROP TABLE` 与 `Catalog.close()` 正常放行不永久锁死；未覆盖跨 scheme 外部路径继续安全拦阻 `DROP`；单表阻塞关闭不拖累健康表回收 Spill；真实表验证批读快照、`LOOKUP` 补产与 `FULL_COMPACTION` 净变化。 |
| SC-005 | 新建连接默认 `60` 秒，显式合法正整数（含存量落盘 `180`）生效，两个历史字段静默忽略；非停机配置、存储路由与正常写入选项契约不变。 |

执行命令与完整场景见 [quickstart.md](quickstart.md)。
