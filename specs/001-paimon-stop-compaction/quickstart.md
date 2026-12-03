# Quickstart: Paimon 停机与恢复验收

**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Related**: [Spec](spec.md) · [契约](contracts/connector-config-and-stop-contract.md) · [Data Model](data-model.md) · [Tasks](tasks.md)

## V01 — 基线与环境

在 `fix/paimon-stop-compaction` 工作树根目录执行，使用 JDK 17 与仓库配置的 Maven 源，固定 Paimon `1.3.2`：

```bash
git merge-base HEAD develop
mvn -version
mvn -B -ntp -pl connectors/paimon-plus-connector -am -DskipTests test-compile
```

## V02 — 取消覆盖、重放双门禁与停机结果（SC-001、SC-002）

```bash
mvn -B -ntp -pl connectors/paimon-plus-connector -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PaimonStopControllerTest,PaimonCompactionExecutorTest,PaimonCompactionLifecycleTest,PaimonTableWriteContextTest,PaimonConnectorStopTest,PaimonServiceCloseTest,PaimonBoundedStopTest,PaimonServiceDdlCompactionFailureTest,PaimonNativeStopContractTest,PaimonDynamicBucketPreflightCleanupTest test
```

- **真实压缩阻塞解阻**：用真实 Paimon Spill 分别构造 `commit.force-compact=true`（`MergeTreeWriter.java:254`）与 sorted-run 超阈值（`MergeTreeWriter.java:212, 262`），锁住业务线程于压缩 `Future`，触发暂停并验证所有受管表均独立收到取消；复现现场 `AbstractFileStoreScan.plan`（`ThreadPoolUtils.java:162`）写中断故障停机，验证同样立即触发取消。
- **重放安全双门禁（防全量丢数 & 防追加重复写）**：
  - 主键 `DEDUPLICATE` 表纯 `CDC` 批次卡在 `prepareCommit(false)` 压缩等待、无未决外部调用时被主动暂停取消：验证 `onStop()` 返回 `SUCCESS_REPLAY_REQUIRED` 并输出 WARN，未确认位点冻结；
  - 含未提交 `INITIAL_SYNC` 缓冲行（`initialBufferedRecordCount > 0`）的表在 `DRAIN` 被取消：验证**必须返回 `FAILED`**（严禁返回 `SUCCESS_REPLAY_REQUIRED`）；
  - 同一未确认 `sourceLane` 下 `BUCKET_UNAWARE` 追加表或无法证明幂等的聚合表（含配置了 `sequence.field` 的 `SUM`）已在 `DRAIN` 提交、另一表被取消：验证**必须返回 `FAILED`**；
  - 对照验证 `SocketTimeoutException`、独立 `IOException`、包裹异常含独立错误、非受控线程中断及 `Error` 均保留 `FAILED`。
- **迟到上下文与前置 DDL 预算**：在取消广播后放行已准入的上下文注册或预检/构造回滚，验证继承取消或安全回滚且不误锁写入 owner；卡住 `dropTable`/`clearTable` 前置排空，验证有界取消且不执行原生删表/清表。

覆盖位点回调正常返回后的同源追加历史，以及由多个来源流共同写入的 `DEDUPLICATE` 表。这两种情况下，后续受控取消保留失败并冻结未确认位点。对跨 Connector 实例重启后尚未加载的历史目标表，持久化位点与写入证明仍需在 Engine 侧验收。

## V03 — 全终态按表交接、防退化池与未决提交禁区（SC-002 至 SC-004）

```bash
mvn -B -ntp -pl connectors/paimon-plus-connector -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PaimonBoundedStopTest,PaimonServicePhysicalTableOwnerTest,PaimonOrphanCompactionCleanerTest,PaimonNativeCommitterCloseTest,PaimonServiceNativeMaintenanceIntegrationTest test
```

- **全终态按表交接**：覆盖 `SUCCESS_COMPACTION_DETACHED`、`FAILED`（现场写中断故障停机 + 慢压缩）与 `FAILED_RETAINED`（表 A 维护/提交器关闭阻塞，表 B 健康），验证所有已取得 `snapshotProof == PROVEN` 的表均在 `onStop()` 返回前释放写入 owner，新实例可立即完成真实写入提交。
- **迟到解锁 vs 未决直接提交禁区**：
  - 表 A 因 `maintainExecutor` 维护慢导致超时保留，截止后维护自然结束并完成 `TableCommitImpl.close()`：验证自动释放旧写入 owner，重试启动成功，原终态保持超时，且不触碰已重置的 `pdkStateMap`；
  - 表 A 在截止时卡在 `tableCommitter.commit(identifier, messages)`，截止后**抛出网络异常退出**（`pendingCommits` 非空、结果未知）：验证 `snapshotProof` 保持 `UNPROVEN`，**严禁自动释放写入 owner**。
- **防单线程退化双池与终态外保留**：锁住槽位 1 中表 A 的 `writer.close()` / `ioManager.close()`，验证表 B 在槽位 2 独立完成 Spill 回收（证伪 `core=0 + LinkedBlockingQueue` 退化）；模拟全槽位饱和后恢复推进；模拟 `ReleaseResult.complete() == false` 时终态外账本仍强可达保留句柄与实际持有的 OS 锁。

## V04 — 跨加载器双门禁与 `AsyncPositionOutputStream` 封闭代关（SC-003、SC-004）

```bash
mvn -B -ntp -pl connectors/paimon-plus-connector -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PaimonServicePhysicalTableOwnerTest,PaimonServiceDdlCompactionFailureTest,PaimonCompactionSpillLifecycleIntegrationTest,PaimonNativeStopContractTest,PaimonSpillLeaseTest,PaimonSpillOwnerIsolationRegressionTest,PaimonSpillIsolatedClassLoaderIntegrationTest,PaimonHadoopFileIoOwnershipTest test
```

- **新旧 Spill 隔离与 `clearTable` 放行**：旧压缩忽略中断期间，新实例以新 UUID Spill 租约正常写入提交及执行 `clearTable`；放行旧压缩退出清理后，新实例快照与租约完好无损。
- **`AsyncPositionOutputStream` `EndEvent` 丢失封闭代关**：
  - 模拟压缩线程带中断标志进入 `SingleFileWriter.abort()` 使 `AsyncPositionOutputStream.java:224` 漏入队 `EndEvent`：
    1. 若底层 `GuardedPositionOutputStream` 仍有在途 `write/flush` 阻塞，验证期间拒绝 `DROP TABLE` 且保持 `Catalog` 开放；
    2. 当本地压缩线程与 `writerStrategy.close()` 退出且在途 `write/flush` 归零后，验证包装层自动封闭并幂等代关底层流、晋升 `pathOutputProof = QUIESCENT`，随后 **`DROP TABLE` 与 `Catalog.close()` 正常放行成功**（不锁死至 Engine 重启）！
  - 对照验证跨 scheme `data-file.external-paths` 未完全受管时保持保守拦阻 `DROP`。
- **同 JVM 跨 PDK `ClassLoader` 门禁可见性与零泄漏**：用两个独立 child-first 连接器 `ClassLoader` 验证 `JvmTableRegistry`（`System.getProperties()` 字符串键和值）对写入 owner 与 `DROP` 门禁双向可见，`dropTable` 拒绝不污染健康 writer，且卸载旧 `ClassLoader` 无自定义类引用残留。

## V05 — 配置兼容与 Paimon 原生 Changelog（SC-004、SC-005）

```bash
mvn -B -ntp -pl connectors/paimon-plus-connector -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PaimonConfigTest,PaimonServiceSyncStopIntegrationTest test
```

- 验证新建/缺省默认 `60` 秒、显式合法值（含存量任务落盘 `180`）保留生效、历史双键任意值静默忽略、`spec.json` 三语仅展示唯一停机超时字段，且 `PaimonSpillOptionsIntegrationTest` 正常通过。
- 对 `LOOKUP` 与 `FULL_COMPACTION`（含同一主键顺序提交 `v0 → v1 → v2` 及更新/删除）验证暂停时批读最新态完整、输出 `pendingChangelogTables` 诊断、恢复触发相关压缩后真实 `StreamTableScan` 流读消费符合 Paimon `1.3.2` 原生契约。

## V06 & V07 — 全模块回归与 Engine 端到端

```bash
mvn -B -ntp -pl connectors/paimon-plus-connector -am test
```

对照 V01 基线核验全模块单测与集成测试通过；在 Engine 验证正常任务、强制压缩等待任务、写中断故障任务与多表慢维护任务的暂停、立即恢复写入、删表门禁与恢复放行、位点一致性及资源收尾。


原生异步输出的 V07 判定需独立检查线程退场。Paimon 1.3.2 的 `AsyncPositionOutputStream` 丢失 `EndEvent` 后可能在空队列上持续轮询。当前测试已验证底层输出封闭、代关、临时文件删除及 `DROP TABLE` 和 `Catalog.close()` 放行。测试结束时会显式停止故障注入产生的原生轮询任务，因此该用例不足以验收旧插件线程和 ClassLoader 的自然退场。
