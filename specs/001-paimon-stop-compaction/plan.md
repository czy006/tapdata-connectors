# Implementation Plan: Paimon 快速停机与安全恢复

**Branch**: `fix/paimon-stop-compaction`
**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Related**: [Spec](spec.md) · [技术依据](research.md) · [Data Model](data-model.md) · [契约](contracts/connector-config-and-stop-contract.md) · [Tasks](tasks.md) · [验收](quickstart.md)

## 技术边界与工程门禁

改动严格限定在 `connectors/paimon-plus-connector`（Java 8 字节码目标、Engine JDK 17、Paimon `1.3.2`、Hadoop `3.3.6`、既有 RocksDB `7.3.1` ABI）。不修改 Tapdata Engine / PDK 框架，不通过 `src/main/overwrite` 覆盖 Paimon 压缩或异步输出类，不改变 `PaimonWriteOptions.runtimeWriteTable`（仅覆盖 `write-buffer-spillable`）的正常运行期选项契约。覆盖全部 5 种分桶模式（`HASH_FIXED`、`HASH_DYNAMIC`、`KEY_DYNAMIC`、`BUCKET_UNAWARE`、`POSTPONE_MODE`）及 `SYNC`/`ASYNC` 快照维护模式。

## 1. 独立取消、重放门禁与业务收口（FR-001 至 FR-005）

1. **不可重置单预算与发布边界**：在 `PaimonStopController` 与 `PaimonServiceLifecycle` 建立基于 `stopTimeoutSeconds`（默认 `60s`）的单调时钟截止点和按表/共享范围在途账本。并发关闭复用同一截止点与唯一终态；回调重入 `close()` 直接返回不自锁。上下文创建与取消令牌发布共享同一门禁边界，广播后到达的已准入上下文在对外可见前自动继承取消或安全回滚。
2. **业务等待感知与无阻塞取消**：在 `PaimonCompactionExecutor.GuardedFuture` 精确记录是否有受管业务线程阻塞于 `Future.get()`（排除清理阶段 `PaimonNativeWriteAccess.syncAll()` 的自身消费等待）。当满足任一触发条件——① 停机前已存在粘滞故障（如宿主 `HazelcastTargetPdkBaseNode.java:2504` 先中断 `writeRecord` 留下的 `AbstractFileStoreScan.plan` 中断异常）；② 监督器观察到前台写缓冲溢出、`DRAIN` 的 `prepareCommit(false)`（`MergeTreeWriter.java:212-265`、`AppendOnlyWriter.java:223`）或 DDL 排空阻塞在压缩 `Future` 上；③ 正常业务排空完成——立即在短锁内发布取消令牌、封闭新压缩提交、取消队列任务，并以 `ExecutionException(StopCompactionCancelled)` 唤醒受阻业务线程（防止 `CompactFutureManager.java:54` 吞掉 `CancellationException` 返回空结果后触发 `AbstractFileStoreWrite.java:254` 内联 `writer.close()`）。物理 `Thread.interrupt()` 异步派发执行，不阻塞监督线程与截止点判定。
3. **严格的重放安全门禁（消除全量丢数与追加表重复写）**：按表推进业务 `DRAIN`（单表常规快速 `IOException` 不阻断其余健康表排空，但抑制全部位点回调）。当主动暂停的受控取消打断某表 `prepareCommit(false)` 时，校验两条硬性安全门禁：
   - **门禁 A（全量防丢数）**：受影响表 `initialBufferedRecordCount == 0`。若存在未提交 `INITIAL_SYNC` 缓冲行（宿主 `HazelcastTargetPdkBaseNode.java:2114-2126, 2510` 可能已在 `TapdataCompleteTableSnapshotEvent` 提前落库该表完成位点），严禁返回成功，必须按 `FAILED` 抛出；
   - **门禁 B（同源流防重复写）**：与受影响表共享未推进 `sourceLane` 且在当前未确认窗口内已提交快照的所有表，其 `PaimonWriteSemanticContract` 必须为幂等主键模式（主键 `DEDUPLICATE` 或采用确定性 `sequence.field` 且仅覆盖字段值的聚合/部分更新主键表）；若含 `BUCKET_UNAWARE` 追加表或无确定顺序、含 `SUM` 等非幂等字段操作的 `AGGREGATE`/`PARTIAL_UPDATE` 表已提交，必须按 `FAILED` 抛出。
   仅同时满足门禁 A、门禁 B 且无独立错误或未决外部提交/位点调用时，才记录 `SUCCESS_REPLAY_REQUIRED` 正常返回并输出重放 WARN，同时冻结受影响批次位点。
4. **单表 DDL 与构造/预检回滚前置保护**：`runTableDdl()` 在首次 `flushTableLocked` 排空前即建立独立 `stopTimeoutSeconds` 截止时间（与全局停机重叠时取更早者）并接入同一压缩等待检测与取消路径；排空被取消、未决或超时则中止后续 `dropTable`/`clearTable`。未发布写上下文的 `PaimonDynamicBucketPreflight` 与 `PaimonTableWriteContextFactory` 回滚开启受限后置清理许可，直接完成本地 `GlobalIndexAssigner`（RocksDB）/`IOManager` 关闭与写入 owner 释放，不被超时门禁误锁。
5. **死代码清理**：移除 `FinalAttempt`、`Decision`、`FINAL_PREPARE`、`FINAL_COMMIT`、`PaimonBucketWriterStrategy.prepareFinalCommit`、`AbstractPaimonBucketWriterStrategy.prepareFinalCommit` 与 `PaimonNativeWriteAccess.hasFinalCompaction`。

## 2. 按表非饥饿关闭、防退化线程池与未决提交禁区（FR-007 至 FR-011）

1. **防退化双后台池与单执行者推进**：轻量观察线程（`0..1`，60s 空闲归零）只做非阻塞状态观测与公平轮转派发，严禁在观察线程或停机调用线程内同步执行阻塞 `close()`。提交器关闭池与本地/共享清理池独立隔离，均配置为**真正有界多槽并发且空闲归零**（如 `corePoolSize = 4, maxPoolSize = 4, keepAliveTime = 60s` + `allowCoreThreadTimeOut(true)` 搭配 `SynchronousQueue`，严禁使用会退化为单线程的 `corePoolSize = 0 + LinkedBlockingQueue` 及 `CallerRunsPolicy`）。每项关闭按 `READY → RUNNING → CLOSED | RETAINED` CAS 单次执行；槽位满时保持 `READY` 待槽位释放后继续派发。
2. **全终态统一的按表写入 Owner 释放**：单表一旦取得 `snapshotProof == PROVEN`（准入已封、在途相关动作退出、`pendingCommits` 为空、维护终止且 `TableCommitImpl.close()` 完成），无论整次停机终态将形成 `SUCCESS_*`、`FAILED`（如现场写中断故障停机）还是 `FAILED_RETAINED`，均先登记该代次 `DROP` 门禁，再按原 token 立即释放写入 owner；在 `onStop()` 返回前已获证明的表严格保证在 `completed.countDown()` 之前释放完毕。
3. **截止后迟到收尾与未决直接提交禁区**：截止点未取得 `snapshotProof` 的表保留原写入 owner。截止后后台仅允许观察既有在途动作自然返回并完成提交器关闭（严禁在宿主 `HazelcastPdkBaseNode.java:521-523` `pdkStateMap.reset()` 后访问 `boundTaskStateMap` 或重试 `filterAndCommit`）：
   - 若原在途动作为 `maintainExecutor` 维护任务自然结束，或写提交明确正向成功返回，且随后 `TableCommitImpl.close()` 成功，则自动晋升 `snapshotProof = PROVEN` 并按原 token 释放写入 owner（不改写原超时终态）；
   - **硬禁区**：若原在途 `tableCommitter.commit(identifier, messages)` 抛出异常退出导致 `pendingCommits` 非空（存储端提交结果未知），必须保持 `snapshotProof = UNPROVEN` 并继续保留写入 owner，严禁自动解锁破坏单调提交身份（`FileStoreCommitImpl.java:260-287`）。
4. **本地 Spill 退役与终态外保留账本**：全部本地访问者（含前台、`MergeSorter`、`KeyValueFileStoreWrite.java:420-425` `LookupLevels` 与 `GlobalIndexAssigner` RocksDB）物理退出后，依次关闭 `writerStrategy` 与 `IOManager`（`FileChannelManagerImpl.java:125-154`），严格核验 `ReleaseResult.complete() && failure() == null`。新增独立于 `controller.finished` 的终态外强引用保留账本，确保任何后置清理或租约退役失败的资源句柄与仍持有的 OS 锁在进程退出前始终强可达。

## 3. 跨加载器双门禁与 `AsyncPositionOutputStream` 封闭代关（FR-010、FR-012）

1. **JVM 级零泄漏跨加载器门禁注册表**：以 `System.getProperties()` 按物理表哈希注册版本化字符串键，托管进程级 `writeOwners` 与 `dropFences`，不存放任何连接器自定义类对象。同 JVM 内无论复用同一连接器 `ClassLoader` 还是热加载产生新 `ClassLoader`，普通写入/`clearTable` 与破坏性 `dropTable` 均共享同一物理互斥视图且不阻碍旧 `ClassLoader` GC。`dropTable` 必须先独占取得 `writeOwners`，再核验 `dropFences` 为空，并在删除完成前持续持有 `writeOwners`；门禁拒绝不污染健康服务的 `stickyWriteFailure`。
2. **`CatalogContext` 受管输出流封闭代关（根除 `EndEvent` 丢失导致的永久锁死）**：
   - 利用 Paimon `1.3.2` 公开接缝 `CatalogContext.create(options, hadoopConf, preferIOLoader, null)`（`CatalogContext.java:88-94`、`FileIO.java:461-472`、`ResolvingFileIO.java:65-67`、`CatalogFactory.java:97-103`、`FileStoreTableFactory.java:89-98`），对连接器仓库 scheme 注入受管 `FileIO`，将 `newOutputStream` 包装为按表代次记账的 `GuardedPositionOutputStream`（统计在途 `inFlightIoCalls` 并支持 `sealed` 封闭）。
   - 当某表代次的 `PaimonCompactionExecutor` 已物理终止且 `writerStrategy.close()` 已返回后，针对因 `AsyncPositionOutputStream.java:199-229` 中断漏入队 `EndEvent` 而未能触发 `out.close()` 的残余压缩临时流，执行 **`sealed = true`（阻断后续任何 `write/flush`）→ 等待 `inFlightIoCalls == 0` → 包装层主动幂等代关底层 `PositionOutputStream` 并清理该代次新建的未引用临时路径。删除或关闭失败时继续保留门禁**。
   - 完成后该代次 `pathOutputProof` 确定性晋升为 `QUIESCENT`，立即按 token 清除 `dropFences`，并在所属 `PaimonService` 全部依赖归零后正常关闭 `Catalog`。路径静默后可恢复删表和 Catalog 关闭。原生空队列轮询任务的退出由 V07 单独验收。对配置了跨 scheme `data-file.external-paths`（`AbstractCatalog.java:343-345`）或自定义未包裹 `FileIO` 的表保持 `UNKNOWN_OR_ACTIVE` 保守防护。

## 4. 配置、Changelog 原生语义与交付顺序（FR-006、FR-011、FR-013）

- 在 `PaimonConfig` 与 `spec.json` 收敛唯一 `stopTimeoutSeconds`（默认 `60s`），静默忽略两个历史键，操作文档明确提示存量任务若已落盘 `180` 可按需改为 `60`。
- 停机诊断输出 `pendingChangelogTables`；集成测试以真实 `StreamTableScan` 分别验证 `LOOKUP` 恢复压缩补产与 `FULL_COMPACTION`（`FullChangelogMergeFunctionWrapper.java:96-125`）同主键 `v0 → v1 → v2` 的净变化。
- 实施顺序：**基础门禁与跨加载器注册表 → 独立取消与重放安全双门禁（US1）→ 受管输出流封闭代关、防退化双池与按表交接（US2）→ 配置收敛、Changelog 验收与全模块回归（US3）**。
