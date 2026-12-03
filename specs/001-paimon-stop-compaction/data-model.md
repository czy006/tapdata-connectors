# Data Model: Paimon 停机与资源交接

**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Related**: [Spec](spec.md) · [Plan](plan.md) · [技术依据](research.md) · [契约](contracts/connector-config-and-stop-contract.md)

字段名定义状态契约与约束不变量；实现优先演进现有 `PaimonStopController`、`PaimonStopResources`、`PaimonCompactionExecutor` 与表上下文。

## 1. 停机操作与重放安全判定（`StopOperation`）

| 字段 / 状态 (`Entity.field`) | 类型与约束不变量 |
|---|---|
| `StopOperation.deadlineNanos` | `long`（正纳秒），来自唯一配置 `StopConfig.stopTimeoutSeconds`（默认 `60`，正整数 `1..Integer.MAX_VALUE`，历史双字段静默忽略）。首次关闭入口按单调时钟固定，重复/并发关闭复用同一截止点。单表 DDL 在首次排空前取 `min(ddlDeadlineNanos, serviceDeadlineNanos)`。 |
| `StopOperation.stopKind` | 枚举：`PAUSE_OR_NORMAL_STOP` \| `FAULT_STOP` \| `TABLE_DDL` \| `INIT_ROLLBACK`。若入口前 `lifecycle.firstFailure() != null`（如宿主暂停先中断 `writeRecord` 留下的粘滞异常），初始即为 `FAULT_STOP`。后续出现任何真实业务/存储/控制错误时不可逆升级为故障态。 |
| `StopOperation.cancellationScope` | 单向发布的取消令牌（含 `ownerId`、作用表集合与原因）。任务停机覆盖全部受管表（含广播后才到达发布边界的迟到上下文）；单表 DDL/回滚仅作用于目标表代次，不污染其他健康表。 |
| `StopOperation.inFlight` | 按表或共享范围登记 `CREATE_CONTEXT`、`WRITE`、`INITIAL_BUFFER`、`BUSINESS_PREPARE`、`DIRECT_COMMIT`、`RETRY_COMMIT`、`OFFSET_CALLBACK`、`MAINTENANCE`、`FINITE_READ`、`DDL` 动作及其退出结果。 |
| `StopOperation.replayRequiredTables` | `Set<String>`。某表允许记入该集合使停机走 `SUCCESS_REPLAY_REQUIRED` 的**充要条件**：① `stopKind == PAUSE_OR_NORMAL_STOP` 且无任何独立错误；② 该表仅在 `BUSINESS_PREPARE` 等待 Compaction `Future` 时被本次 `cancellationScope` 主动打断（尚未进入外部 `commit` 或 `offset` 回调）；③ 该表 `initialBufferedRecordCount == 0`（无未提交的 `INITIAL_SYNC` 缓冲行）；④ 与该表共享未推进 `sourceLane` 且在当前未确认窗口内已提交快照的所有表，其 `PaimonWriteSemanticContract` 均为重放幂等模式（主键 `DEDUPLICATE` 或采用确定性 `sequence.field` 且仅覆盖字段值的聚合/部分更新主键表）。违反任一条均须归入失败（`FAILED` / `FAILED_RETAINED`）。 |
| `StopOperation.terminal` | 单次原子发布的不可变终态（`SUCCESS` \| `SUCCESS_REPLAY_REQUIRED` \| `SUCCESS_COMPACTION_DETACHED` \| `FAILED` \| `FAILED_RETAINED`）。必须在所有已取得 `TableGeneration.snapshotProof == PROVEN` 的表完成 `DROP` 门禁登记与写入 owner 移除**之后**、`completed.countDown()` **之前**发布。 |

位点回调返回只确认调用完成。当前 Connector 实例保留每个来源流首次被目标表接收的 CDC 代次，结合同表已提交代次识别可能被重放的候选。目标表曾接收多个来源流时，本实现无法证明重放有稳定的共同顺序，停机保守失败。

## 2. 表代次、双门禁与三类退出证明（`TableGeneration` & `JvmTableRegistry`）

| 字段 / 状态 (`Entity.field`) | 推进条件与安全不变量 |
|---|---|
| `JvmTableRegistry.writeOwners` | 存放于 `System.getProperties()` 包含物理表哈希的版本化属性键下（单个 `ownerToken` 字符串，**严禁包含非 JDK 核心类实例**以防钉死插件 `ClassLoader`）。保护同 JVM（含不同 PDK 插件 `ClassLoader`）内同一物理表的快照写入与维护互斥。 |
| `JvmTableRegistry.dropFences` | 存放于 `System.getProperties()` 包含物理表哈希的版本化属性键下（字符串编码的 `ownerToken` 集合）。保存所有仍存在表目录访问/输出风险的旧代次 `ownerToken`。先登记 `dropFences` 再释放 `writeOwners`；任何 `dropTable` 在独占取得 `writeOwners` 后检查 该物理表无 `dropFences` 属性才允许执行删除，删除完成前保持持有 `writeOwners`。 |
| `TableGeneration.snapshotProof` | `UNPROVEN → PROVEN`。充要条件：① 本表旧写入、提交、位点与维护准入已封闭；② 所有在途写、准备、提交、位点动作已退出；③ **`pendingCommits` 为空**（无结果未知的未确认直接提交；若在途 `DIRECT_COMMIT` 在截止点后以异常返回导致结果未知，必须保持 `UNPROVEN`，严禁自动解锁）；④ `PaimonNativeCommitterClose` 已确认维护线程终止且底层 `TableCommitImpl.close()` 成功返回。 |
| `TableGeneration.localUsers` | 追踪本上下文全部本地磁盘访问者（前台写/预检线程、`PaimonCompactionExecutor` 工作线程）。仅当本地访问者归零（`compactionLifecycle.isTerminated() == true` 且前台退出）后，才允许进入 `Writer → IOManager → Spill Lease` 关闭序列。 |
| `TableGeneration.trackedOutputs` | 对经 `CatalogContext` `preferIOLoader` 包裹的表路径，记录本代次创建的 `GuardedPositionOutputStream` 集合及其各自 `inFlightIoCalls`（在途 `write/flush/close` 计数）与 `sealed` 标志。 |
| `TableGeneration.pathOutputProof` | `UNKNOWN_OR_ACTIVE → QUIESCENT`。晋升条件二选一：① 从未创建表输出流；或 ② 该表不含跨 scheme 外部路径且输出流全部由 `GuardedPositionOutputStream` 跟踪、`localUsers` 已归零且 `writerStrategy.close()` 已完成、所有残余未关闭的压缩临时输出流均已被标记 `sealed = true`、各自 `inFlightIoCalls == 0` 且已由包装层幂等关闭底层流。晋升为 `QUIESCENT` 后按 `ownerToken` 幂等移除 `JvmTableRegistry.dropFences` 中的对应项。若表含未受跟踪路径且曾启动过压缩写出，则保持 `UNKNOWN_OR_ACTIVE` 直至进程退出。 |
| `TableGeneration.spillReleaseProof` | 仅当 `writerStrategy.close()` 与 `ioManager.close()` 均无异常完成，且 `PaimonSpillDirCleaner.releaseAfterClose` 返回 `ReleaseResult.complete() && failure() == null` 时为 `true`，此时才从保留账本注销该 Spill 作用域；否则转入终态外保留账本，强引用保留句柄与实际仍持有的 OS 锁。 |
| `ServiceSharedLedger.catalogUsers` | 统计当前 `PaimonService` 下全部活跃有限读、构造/预检、在途 DDL、未取得 `snapshotProof` 的表以及 `pathOutputProof != QUIESCENT` 的表代次；归零后才向后台关闭池派发 `catalog.close()`。 |

## 3. 有界后台推进与防退化线程池模型（`BoundedCloseDispatcher`）

| 字段 / 状态 (`Entity.field`) | 约束不变量 |
|---|---|
| `BoundedCloseDispatcher.observer` | `0..1` 守护观察线程（60s 空闲归零），只做非阻塞状态轮询（检查维护终止、压缩执行器终止、`inFlightIoCalls == 0`）与任务派发，**严禁在观察线程内直接调用可能阻塞的原生 `close()` 或文件删除**。 |
| `BoundedCloseDispatcher.committerClosePool` | 提交器关闭池：固定有界容量 `N >= 2`（例如 `corePoolSize = 4, maxPoolSize = 4, keepAlive = 60s` + `allowCoreThreadTimeOut(true)`，或 `SynchronousQueue` 配有界 `maxPoolSize >= 2`；**严禁使用 `corePoolSize = 0 + LinkedBlockingQueue` 以防 JDK `ThreadPoolExecutor` 退化为单线程**，且严禁 `CallerRunsPolicy`），专门执行原生 `TableCommitImpl.close()`，隔离慢提交器关闭。 |
| `BoundedCloseDispatcher.localCleanupPool` | 本地与共享资源关闭池：同样满足有界并发 `M >= 2` 且空闲 60s 归零、无单线程退化、不回退调用者线程，执行 `syncAll → writerStrategy.close → GuardedPositionOutputStream.fenceAndClose → ioManager.close → releaseAfterClose` 及最终 `catalog.close()`。每项资源按 `READY → RUNNING → CLOSED \| RETAINED` 单执行者 CAS 推进；槽位满时保持 `READY` 留在账本待空闲槽位重试。 |
| `RetainedResourceLedger.entries` | 独立于 `PaimonStopController.finished` 的类加载器级强引用账本（修复现有 `controller.retain()` 在 `finished == true` 后直接返回导致后置清理失败漏留强引用的问题），确保任何截止点后关闭/退役失败的资源与 OS 锁在进程退出前始终强可达。 |

## 4. 受控 Compaction Future（`GuardedCompactionFuture`）

- 记录当前是否有受管业务线程阻塞在该 `Future.get()` 上（排除清理阶段 `nativeWriteAccess.syncAll()` 的自身消费等待）。
- 收到取消令牌后：立即封闭新任务提交（抛受控 `StopSubmissionRejected`），将队列任务与运行任务的 `Future` 标记受控取消身份并以 `ExecutionException(StopCompactionCancelled)` 唤醒业务等待线程（防止 Paimon `CompactFutureManager.java:54` 吞掉 `CancellationException` 返回 `Optional.empty()` 后触发 `AbstractFileStoreWrite.java:254` 内联 `writer.close()`），而物理 `Thread.interrupt()` 交由后台异步触发以免阻塞监督线程，真实 `executor.isTerminated()` 仍由底层 Worker `finally` 退场单独证明。
