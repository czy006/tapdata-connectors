# Contracts: Paimon 停机、表交接与恢复

**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Spec**: [spec.md](../spec.md) · **Data Model**: [data-model.md](../data-model.md) · **Research**: [research.md](../research.md)

## 1. 配置与时间契约（FR-005、FR-006）

- `spec.json` 按现有整数表单仅暴露 `stopTimeoutSeconds`，范围 `1..Integer.MAX_VALUE`，默认 `60`。延续显式合法正整数，包括存量任务 JSON 中由旧版前端默认值持久化保存的 `180`（存量任务升级后如需 60 秒上限可在节点配置中改为 `60`，常规暂停因立即取消压缩仍秒级返回）。
- 缺省或 `null` 按现有连接/节点合并规则取生效值，无显式值时为 `60`。非法、非整数、溢出值或与生效预算冲突的表级值继续校验拒绝。`finalCompactionTimeoutSeconds` 与 `compactionCancelGraceSeconds` 在连接、节点与 `tableConfig` 中静默剥离忽略（含空值与旧非法值），并从 `spec.json` 表单及 `en_US`/`zh_CN`/`zh_TW` 词条中移除。
- 任务预算从首次 `onStop()` / `PaimonService.close()` 入口按单调时钟计算，并发关闭共享不可重置截止点与唯一终态。独立单表 DDL 预算在首次排空（`flushTableLocked`）前建立，与服务停机重叠时取更早截止点。

## 2. 停机结果与写入 Owner 释放契约（FR-001 至 FR-005、FR-008、FR-011）

| 停机结果 | 判定条件 | `onStop()` 返回与位点契约 | 物理表写入 Owner 处置 |
|---|---|---|---|
| `SUCCESS` | 正常排空和确认完成，全部本地与共享资源已在预算内关闭 | 正常返回，保留已确认位点 | 返回前全部已释放 |
| `SUCCESS_REPLAY_REQUIRED` | 仅本次主动暂停发出的受控取消打断业务 `prepareCommit(false)`，**且**受影响表 `initialBufferedCount == 0`（无未提交全量缓冲行），**且**同一未确认 `sourceLane` 内已提交表均具备幂等主键契约（排除 `BUCKET_UNAWARE` 与无法证明幂等的聚合/部分更新表，包括无确定顺序或使用 `SUM` 等非幂等字段操作的表），**且**无独立错误或未决外部提交/位点调用 | 正常返回，输出带表与原因的 WARN，受影响批次位点严禁推进（交由恢复重放） | 已取得 `snapshotProof == PROVEN` 的表在返回前先发布所需 `DROP` 门禁再释放写入 owner |
| `SUCCESS_COMPACTION_DETACHED` | 业务排空与位点确认已完成，无重放告警与业务错误，全部表 `snapshotProof == PROVEN`，仅后台压缩/输出/本地清理转入后台收尾 | 正常返回并输出 WARN 报告后台退场状态 | 全部表在返回前先发布所需 `DROP` 门禁再释放写入 owner |
| `FAILED` | 存在前置粘滞故障（如宿主暂停先调 `HazelcastTargetPdkBaseNode.java:2504` `shutdownNow()` 打断 `AbstractFileStoreScan.plan` 产生的通用 `InterruptedException`）、独立业务/存储/提交/位点/控制故障，或受控取消打断了含未提交 `INITIAL_SYNC` 缓冲 / 非幂等同源流提交的 `DRAIN`，且**全部受管表均已取得 `snapshotProof == PROVEN`** | **抛出原始失败异常**（不推进未确认位点；宿主 `HazelcastPdkBaseNode.java:525-527` 在关闭路径记录告警并释放节点） | **与业务失败正交**：全部已取得 `snapshotProof == PROVEN` 的表（含仍有后台脱离压缩的表）在抛出返回前同样先发布所需 `DROP` 门禁再**释放写入 owner**，保障立即重启不报占用 |
| `FAILED_RETAINED` | 到达截止点时至少一张表 `snapshotProof == UNPROVEN`（仍有未退出的前台写入、未确认的 `pendingCommits` 写提交、在途位点回调或未关闭的提交器/过期维护） | 抛出超时或原始主因异常（原始错误保留，超时附加为 suppressed 或主因）；终态不可逆冻结 | **逐表独立分流**：`snapshotProof == PROVEN` 的健康表在返回前发布 `DROP` 门禁并**释放写入 owner**；`snapshotProof == UNPROVEN` 的表**保留写入 owner** |

### 重放与异常识别细则

- `SocketTimeoutException` 虽继承自 `InterruptedIOException`，但无本次受控取消授权，必须按真实网络 I/O 故障保留，严禁归入受控取消（FR-004）。
- 多桶表在 `AbstractFileStoreWrite.prepareCommit`（`AbstractFileStoreWrite.java:203-267`）逐桶准备中途被取消打断时，前序桶已被 `drainIncrement()` 抽出的未提交增量随该已失败的 `PaimonTableWriteContext` 一并废弃，严禁复用该 writer 继续提交。

## 3. 物理表双门禁、受管输出封闭代关与跨加载器共享契约（FR-007 至 FR-012）

| 资源 / 动作 | 放行与保护契约 |
|---|---|
| **JVM 级跨加载器协调载体** | 写入 owner 表与物理表 `DROP` 代次门禁表均通过 `System.getProperties()` 注册版本化键名，值**仅限 JDK 引导类加载器核心类型**（字符串属性键与属性值），严禁存入任何连接器自定义类实例，确保同 JVM 内不同 PDK 插件 `ClassLoader` 互斥可见且零 Metaspace 泄漏。 |
| **普通写入与 `clearTable` 接管** | 仅要求目标物理表无活跃写入 owner。旧实例单表取得 `snapshotProof == PROVEN` 并在释放前登记好未静默旧代次 `DROP` 门禁后，新实例即可注册写入 owner 执行正常写入或元数据快照级 `clearTable`（Paimon `TableCommitImpl.java:174` `truncateTable` 不删除物理目录）。 |
| **截止点后自动释放写入 owner** | 仅当超时保留的表满足 **`pendingCommits` 为空（或原在途写提交明确正向返回成功）**、所有在途前台/维护动作自然退出且 `tableCommitter` 关闭成功后，后台才将该表晋升为 `snapshotProof = PROVEN` 并按原 token 自动释放写入 owner（严禁在宿主 `HazelcastPdkBaseNode.java:521-523` `pdkStateMap.reset()` 后访问任务状态或重试 `filterAndCommit`；若在途写提交抛错导致结果未知，永久保留该代次写入 owner 直至旧进程退出或人工核实）。 |
| **`DROP TABLE` 破坏性删表** | 无论是否存在本地写上下文，均须先取得该物理表的独占写入 owner，再检查该物理表的旧代次 `DROP` 门禁集合为空，并在 `catalog.dropTable`（`FileSystemCatalog.java:121-126`）完成前持续持有写入 owner；若旧代次门禁非空则抛出可识别异常拒绝删表，且**不写入健康服务的 `stickyWriteFailure`**。 |
| **表路径异步输出（`pathOutputProof`）** | 对经 `CatalogContext` `preferIOLoader`（`CatalogContext.java:88-94`、`FileIO.java:461-472`、`ResolvingFileIO.java:65-67`、`CatalogFactory.java:97-103`）受管包裹的表路径：包装流 `GuardedPositionOutputStream` 统计在途 `write/flush/close` 调用数。当本地压缩执行器物理终止且 `writerStrategy.close()` 返回后，对因 Paimon `AsyncPositionOutputStream.java:199-229` 漏入队 `EndEvent` 而未关闭的压缩临时输出流执行**封闭（拒绝后续 `write/flush`）→ 等待在途调用数归零 → 幂等代关底层流并静默清理临时路径**，完成后晋升 `pathOutputProof = QUIESCENT` 并撤销该代次 `DROP` 门禁。仅当表配置了跨 scheme `data-file.external-paths`（`AbstractCatalog.java:343-345`）或自定义未包裹 `FileIO` 导致无法完整归属输出时，保持 `UNKNOWN_OR_ACTIVE` 直至进程退出。 |
| **本地 Spill / Lookup / RocksDB** | 该上下文全部前台与 `PaimonCompactionExecutor` 本地访问者退出后，在独立有界后台槽位依次关闭 `writerStrategy`（含 `LookupLevels` 与 `GlobalIndexAssigner` RocksDB）及 `IOManager`；仅当 `PaimonSpillDirCleaner.releaseAfterClose` 返回 `ReleaseResult.complete() && failure() == null` 时注销强引用，否则保留句柄与实际仍持有的 OS 锁。 |
| **共享 `Catalog/FileIO`** | 仅当所属 `PaimonService` 的全部有限读、构造/预检、DDL、未证表提交维护以及各旧代次 `pathOutputProof` 均已静默后，由后台有界关闭槽位执行 `catalog.close()`。 |

## 4. Changelog 验收契约（FR-013）

| 模式 | Paimon `1.3.2` 原生语义与恢复验收 |
|---|---|
| 普通批读 | 暂停返回后立即读取已确认业务提交形成的当前表快照，核对主键去重、聚合或 Append 内容零丢失。 |
| `LOOKUP` | 暂停取消未完成压缩后允许静默期延迟；恢复写入（或外部压缩）使包含相关 L0 输入的 `LookupMergeTreeCompactRewriter` 成功提交 COMPACT 快照后，流式读端（`StreamTableScan`）核对完整变更与 RowKind。 |
| `FULL_COMPACTION` | 按 `FullChangelogMergeFunctionWrapper.java:96-125` 验收两次全量压缩之间的净状态差异（如同一新主键依次提交 `v0 → v1 → v2` 后首次全量压缩产出 `INSERT:v2`，对已有键更新/删除产出与上一全量结果的净变更）。 |
| `NONE` / `INPUT` | 沿用原生同步产出或快照差读取语义，暂停/恢复前后无额外压缩补产依赖。 |

## 5. 非阻塞诊断契约（FR-011）

保持非阻塞 `PaimonStopLog` 输出 `[paimon-stop]`：终态日志包含 `outcome`、`elapsedMs`、`remainingMs`、`cancelRequested`、`executorTerminated`、`replayRequiredTables`、`detachedTables`、`retainedOwners`、`untrackedOutputTables`、`pendingChangelogTables` 与 `inFlightAction`；后台独立输出 `owner-released-after-timeout`、`output-stream-fenced-closed`、`drop-fence-cleared`、`drop-fence-retained`、`cleanup-capacity-exhausted` 与 `orphan-spill-release-incomplete`。
