# Tasks: Paimon 快速停机与安全恢复

**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Input**: [Spec](spec.md) · [Plan](plan.md) · [Data Model](data-model.md) · [契约](contracts/connector-config-and-stop-contract.md) · [验收编号与命令](quickstart.md)

路径以工作树根目录为基准。已勾选项已在当前分支实现并有 Connector 本地测试覆盖。Engine 端到端验收和 Paimon 原生异步线程退场另行记录。

## Phase 1: Setup（基线与可控测试支架）

- [x] T001 确认工作分支 `fix/paimon-stop-compaction` 基线为 `develop@eec0f02c2` 并执行基线编译与测试快照，涉及 `connectors/paimon-plus-connector/pom.xml`。验证 V01。
- [x] T002 扩展可控单调时钟、构造/准备/提交/维护/异步流阻塞锁存器与跨类加载器测试辅助，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonStopTestSupport.java`。验证 V02、V03、V04。

---

## Phase 2: Foundational（核心停机门禁、防退化调度池与跨加载器注册表）

- [ ] T003 建立单次不可重置截止点、停机类别与按表/共享在途动作账本（`data-model.md` `StopOperation.deadlineNanos`, `data-model.md` `StopOperation.stopKind`, `data-model.md` `StopOperation.cancellationScope`, `data-model.md` `StopOperation.inFlight`, `data-model.md` `StopOperation.terminal`）及带超时 `awaitQuiescence`，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonStopController.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/commit/PaimonServiceLifecycle.java`。验证 V02。
- [x] T004 [P] 建立终态外强引用保留账本与受限的已证表后置本地销毁许可（`data-model.md` `RetainedResourceLedger.entries`），修复 `controller.finished` 后 `retain()` 短路漏留句柄问题，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonStopResources.java`。验证 V03、V04。
- [x] T005 [P] 实现基于 `System.getProperties()` 纯 JDK 核心类型的跨 PDK `ClassLoader` 物理表写入 owner 与旧代次 `DROP` 门禁注册表（`data-model.md` `JvmTableRegistry.writeOwners`, `data-model.md` `JvmTableRegistry.dropFences`，零连接器自定义类实例），涉及新增 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonJvmTableRegistry.java`。验证 V04。
- [x] T006 [P] 在提交器包装层分离非阻塞维护停止通知、终止观测与单执行者原生 `TableCommitImpl.close()`，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonNativeCommitterClose.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonStreamTableCommitter.java`。验证 V03。
- [x] T007 [P] 实现轻量观察线程与防单线程退化的双有界关闭池（`data-model.md` `BoundedCloseDispatcher.observer`, `data-model.md` `BoundedCloseDispatcher.committerClosePool`, `data-model.md` `BoundedCloseDispatcher.localCleanupPool`：`corePoolSize = maxPoolSize >= 2` + `allowCoreThreadTimeOut(true)`，禁用 `CallerRunsPolicy`），涉及新增 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonOrphanCompactionCleaner.java`。验证 V03。

---

## Phase 3: User Story 1 - 快速暂停并严格保护全量与增量重放边界（P1 MVP）

- [x] T008 [P] [US1] 为受控压缩取消、队列排空取消、`AsyncPositionOutputStream` 的 `RuntimeException(InterruptedException)` 包装链放行及 `SocketTimeoutException`/独立 `IOException`/`Error` 保留编写单测，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonCompactionExecutorTest.java` 与 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonCompactionLifecycleTest.java`。验证 V02。
- [x] T009 [P] [US1] 为重放安全双门禁编写红绿单测：主动暂停无全量缓冲且同源流幂等时返回 `SUCCESS_REPLAY_REQUIRED`；含未提交 `INITIAL_SYNC` 缓冲行、同源流含 `BUCKET_UNAWARE`/无序聚合表已提交、或通用中断/存储错误时必须返回 `FAILED`，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonTableWriteContextTest.java` 与 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonConnectorStopTest.java`。验证 V02。
- [ ] T010 [P] [US1] 为真实 Paimon `1.3.2` `commit.force-compact=true`、sorted-run 超阈值阻塞 `prepareCommit(false)`、现场 `AbstractFileStoreScan.plan` 写中断故障停机、迟到注册上下文与 DDL 前置排空阻塞编写测试，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonServiceCloseTest.java`、`connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonBoundedStopTest.java` 与 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonServiceDdlCompactionFailureTest.java`。验证 V02。
- [x] T011 [US1] 实现脱离 `FinalAttempt` 的业务等待感知、异步物理中断与异常全图分类器，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonCompactionExecutor.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonCompactionLifecycle.java`。验证 V02。
- [ ] T012 [US1] 接入独立监督取消广播、迟到上下文取消继承、`SUCCESS_REPLAY_REQUIRED` 全量/幂等双门禁判定（`data-model.md` `StopOperation.replayRequiredTables`）以及 DDL 前置截止时间与预检/构造回滚清理，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonService.java`、`connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonTableWriteContext.java`、`connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonTableWriteContextFactory.java`、`connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonDynamicBucketPreflight.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/PaimonConnector.java`。验证 V02。
- [x] T013 [US1] 移除停机专用的 `prepareFinalCommit`、`hasFinalCompaction` 及残留 `FinalAttempt` 调用入口，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/bucket/PaimonBucketWriterStrategy.java`、`connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/bucket/AbstractPaimonBucketWriterStrategy.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonNativeWriteAccess.java`。验证 V02、V06。

**Checkpoint (US1)**：全部压缩阻塞、写中断故障、迟到构造与 DDL 均能独立收到取消；全量未刷盘与非幂等同源流绝不误判为成功重放。

---

## Phase 4: User Story 2 - 按表交出写入 owner，精确收敛异步输出、`DROP` 门禁与 Spill（P1）

- [x] T014 [P] [US2] 为双有界关闭池编写单槽阻塞不拖累健康表、全槽饱和入账重试、后置 `ReleaseResult` 失败强引用留存与共享 `Catalog` 延迟关闭测试，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonOrphanCompactionCleanerTest.java`。验证 V03。
- [x] T015 [P] [US2] 为全终态（含 `FAILED`）按表交出写入 owner、维护迟到完成自动解锁、以及**未决直接提交异常退出（`pendingCommits` 非空）严禁自动解锁**编写单测，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonBoundedStopTest.java` 与 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonServicePhysicalTableOwnerTest.java`。验证 V03。
- [x] T016 [P] [US2] 为 `CatalogContext` 受管 `GuardedPositionOutputStream` 封闭代关（模拟 Paimon `AsyncPositionOutputStream` 中断漏发 `EndEvent` 后仍能待在途 `write/flush` 归零代关底层流、放行 `DROP TABLE` 与 `Catalog.close()`）、跨 scheme 外部路径保守保留、以及同 JVM 多 `ClassLoader` 门禁可见性编写真实集成测试，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonServicePhysicalTableOwnerTest.java`、`connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonCompactionSpillLifecycleIntegrationTest.java` 与 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonSpillIsolatedClassLoaderIntegrationTest.java`。验证 V04。
- [x] T017 [P] [US2] 基于 `CatalogContext` `preferIOLoader` 实现受管 `FileIO` 与 `GuardedPositionOutputStream`（跟踪在途 `inFlightIoCalls`、支持压缩终止后 `sealed` 封闭与底层流幂等代关清理，推进 `data-model.md` `TableGeneration.trackedOutputs` 与 `data-model.md` `TableGeneration.pathOutputProof`），涉及新增 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/fs/PaimonGuardedFileIO.java` 并在 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonService.java` 初始化 `CatalogContext` 时接入。验证 V04。
- [x] T018 [US2] 实现表级本地访问者归零证明、Writer/Lookup/RocksDB → `IOManager` → `ReleaseResult` 严格校验退役顺序及快照静止证明判定（`data-model.md` `TableGeneration.localUsers`, `data-model.md` `TableGeneration.spillReleaseProof`, `data-model.md` `TableGeneration.snapshotProof`：明确排除 `pendingCommits` 非空的未知提交），涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/write/PaimonTableWriteContext.java`。验证 V03、V04。
- [x] T019 [US2] 接通全终态（`SUCCESS_*`/`FAILED`/`FAILED_RETAINED`）按表先发 `DROP` 门禁再释放写入 owner、截止后仅针对确定安全表的自动解锁、独占写入权限下的 `dropTable` 旧代次核验（不误拦 `clearTable`、拒绝不写 `stickyWriteFailure`）及共享 `Catalog` 引用归零关闭（`data-model.md` `ServiceSharedLedger.catalogUsers`），涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonService.java`、`connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonStopController.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonOrphanCompactionCleaner.java`。验证 V03、V04。

**Checkpoint (US2)**：故障与超时场景下已证表立即释放写入 owner；异步写入任务在生产者中断或遗漏关闭时自然退出，随后放行已清理路径的 `DROP TABLE` 和 `Catalog.close()`；未决异常提交严格保锁；跨 `ClassLoader` 门禁共享且注册表无插件类型引用。

---

## Phase 5: User Story 3 - 配置精简兼容及恢复后的 Paimon 原生读端语义（P1）

- [x] T020 [P] [US3] 为默认 `stopTimeoutSeconds=60`、显式合法值（含存量 `180`）保留、连接/节点/表级两个历史键静默忽略及 `spec.json` 三语字段精简编写契约测试，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/config/PaimonConfigTest.java`。验证 V05。
- [x] T021 [P] [US3] 为 `LOOKUP` 与 `FULL_COMPACTION`（含同主键 `v0 → v1 → v2` 净变化 `INSERT:v2` 与已存在键更新/删除）编写暂停批读快照完整、诊断提示 `pendingChangelogTables` 及恢复压缩后 `StreamTableScan` 消费验证测试，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/service/PaimonServiceSyncStopIntegrationTest.java`。验证 V05。
- [x] T022 [P] [US3] 更新 `stopTimeoutSeconds` 默认值为 `60` 并移除 `finalCompactionTimeoutSeconds`、`compactionCancelGraceSeconds` 表单字段与三语词条，涉及 `connectors/paimon-plus-connector/src/main/resources/spec.json`。验证 V05。
- [x] T023 [US3] 在配置加载与服务入口收敛单一 `stopTimeoutSeconds`（静默剥离两个历史键）并完善终态及后台事件的非阻塞 `[paimon-stop]` 诊断字段，涉及 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/config/PaimonConfig.java`、`connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonService.java` 与 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/service/PaimonStopController.java`。验证 V05。

---

## Phase 6: Polish（存量测试迁移、三语运维文档与全量验收）

- [x] T024 [P] 迁移旧停机最终压缩测试套件，仅替换旧 `FINAL_PREPARE`/`FINAL_COMMIT` 预期，完整保留 Paimon `1.3.2` 原生特征探针与正常业务提交/Spill 保护断言，涉及 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonFinalCompactionTest.java`、`connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonFinalCompactionIntegrationTest.java`、`connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonFinalPrepareBucketModeIntegrationTest.java` 与 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/write/PaimonNativeStopContractTest.java`。验证 V06。
- [x] T025 [P] 更新中英繁三语操作文档（说明新建默认 60s 与存量任务显式 `180` 兼容提示、`SUCCESS_REPLAY_REQUIRED` 告警条件、超时后安全解锁与未决提交保锁边界、`DROP` 保护及 `LOOKUP`/`FULL_COMPACTION` 恢复补产语义），涉及 `connectors/paimon-plus-connector/src/main/resources/docs/paimon_zh_CN.md`、`connectors/paimon-plus-connector/src/main/resources/docs/paimon_en_US.md` 与 `connectors/paimon-plus-connector/src/main/resources/docs/paimon_zh_TW.md`。验证 V05。
- [ ] T026 执行 `quickstart.md` V01–V07 全模块回归与 Engine 端到端验证，核对零泄漏线程、零泄漏 `ClassLoader`、零残留已证 Spill 目录，涉及 `connectors/paimon-plus-connector/pom.xml`。验证 V06、V07。
- [x] T027 修补 Paimon 1.3.2 的异步结束事件，登记单流任务供受管残余输出退场。验证生产者中断和遗漏关闭、隔离缓存池工作线程自然退场、Spill 与 DROP 回归。

## 当前验收结果与缺口

- V06 使用 JDK 17 运行 Connector Reactor 全量回归。Paimon 模块共 1392 项，1391 项通过，RustFS 集成 1 项因缺少测试环境跳过。
- V02 已验证两条真实 `prepareCommit(false)` 压缩等待路径、全量与同源流重放边界、以及 DDL 失效保护。仍需在 Engine 入口重放现场 `AbstractFileStoreScan.plan` 写线程中断和构造迟到回滚。
- V04 已验证原生异步任务在中断或漏调用关闭时自然退出，受管输出代关、残留文件清理、跨加载器门禁和跨 scheme 路径保留。隔离插件中的缓存池工作线程通过空闲超时自然退场。Engine 实际插件卸载与端到端 V07 仍待验收。

- 复审修订覆盖 `clearTable` 真正截断的准入、截止点后才返回的 Catalog、Spill IOManager 与 KEY_DYNAMIC RocksDB 资源释放、以及未决提交与本地 Spill 退役分离。跨实例来源位点持久化证明仍需 Engine 侧证据。

## 依赖与执行顺序

- **Phase 1 → Phase 2**：`T003`~`T007` 构成后续全部故事的共享底座（其中 `T004`~`T007` 互不冲突可并行）。
- **Phase 3 (US1)**：`T008`~`T010` 先行固定红灯测试，再实施 `T011` → `T012`，并与 `T024` 协同收口 `T013`。
- **Phase 4 (US2)**：`T014`~`T017` 可与 US1 并行准备，随后在 `T018` → `T019` 汇合验证全终态交接与受管输出流封闭代关。
- **Phase 5 (US3) & Phase 6**：`T020`/`T022`/`T025` 可独立并行，最后在 `T023`/`T021`/`T026` 完成合拢与全量门禁。
