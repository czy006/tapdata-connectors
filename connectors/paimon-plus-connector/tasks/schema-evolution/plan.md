# Implementation Plan: Paimon Plus 目标端 Schema Evolution（V1）

> **Source Spec**：[SPEC-paimon-schema-evolution.md](../../src/doc/specs/SPEC-paimon-schema-evolution.md)（V1.0）\
> **Task List Target**：[todo.md](todo.md)（本计划唯一任务清单）\
> **工作分支**：`feat/paimon-schema-evolution`（基于 `develop@44d562a5003e059123346baadfbeadc33e2c6259`）\
> **存放隔离说明**：模块既有 `tasks/plan.md`、`tasks/todo.md` 与 `tasks/spill-owner-isolation/*` 均为其他特性的历史记录，本计划独立存放于 `tasks/schema-evolution/`，严禁覆写既有文件。\
> **参考源码固定基线**：
> - Apache Paimon `release-1.3.2`：`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
> - TapData Engine (`tapdata`)：`65add935fdee7fa6bccb5abfb85555b973d69697`
> - TapData PDK (`tapdata-common-lib`)：`b09e683c27808598c01d85ab53cb29d500956d8f`
> - Connector (`tapdata-connectors`)：`44d562a5003e059123346baadfbeadc33e2c6259`

---

## 1. Overview（总体概述）

本计划在 `connectors/paimon-plus-connector` 内通过独立子包 `io.tapdata.connector.paimon.ddl` 实现 Paimon 1.3.2 目标端 Schema Evolution，覆盖且仅覆盖 TapData 引擎下发的 3 类字段级 DDL 事件（`TapNewFieldEvent`、`TapAlterFieldNameEvent`、`TapAlterFieldAttributesEvent`），不注册删列能力（`TapDropFieldEvent`），不改动 `tapdata` 引擎或 PDK。

全部类型兼容性判定、键角色保护、重放幂等与元数据降级策略均严格对齐 Apache Paimon `release-1.3.2` 源码，在 `spec.json` 目标节点配置中新增 `incompatibleDdlPolicy`（默认 `FAIL`，可选 `SKIP`，支持 `x-perTable`），并复用 `PaimonService` 既有表级锁、微批缓冲 drain、旧 writer 关闭与派生缓存失效基础设施，避免继续扩大 `PaimonService.java`。

---

## 2. Architecture Decisions（架构决策与源码依据）

| ID | 架构决策 | 理由与参考源码证据 |
| --- | --- | --- |
| **AD-01** | 新增独立子包 `io.tapdata.connector.paimon.ddl`，将规划（Planner）、类型矩阵（Compatibility）、键角色（KeyRoles）、执行编排（Executor）与宿主生命周期（TableDdlHost）彻底解耦 | `PaimonService.java` 已达 3,702 行；规划器与类型矩阵保持纯函数零 IO，使单元测试与边界变异检验脱离 Catalog/文件系统依赖，同时 `PaimonService` 仅增约 50 行薄桥接。 |
| **AD-02** | 复用 `PaimonDataTypeConverter.toPaimonDataType`，不另建第二套类型解析器 | 建表与演进共享同一类型映射契约（`PaimonDataTypeConverter.java:30-91, 441-471`、`spec.json:933-1074`）。 |
| **AD-03** | 在 Paimon 1.3.2 `DataTypeCasts` + `CastExecutors` 之上叠加连接器无损扩宽白名单 + `SUPERSET_NOOP` 判定 | Paimon 1.3.2 `CoreOptions.DISABLE_EXPLICIT_TYPE_CASTING` 默认 `false`（`CoreOptions.java:1897-1903`），原生会放行 `BIGINT->INT`、`STRING->INT`、`DECIMAL` 缩窄、`VARCHAR` 截断等读时有损/崩溃转换（`SchemaManager.java:438-447`、`NumericPrimitiveCastRule.java:44-57`、`StringToNumericPrimitiveCastRule.java:44-60`、`Decimal.java:182-186`、`BinaryStringUtils.java:360-385`）。同时门禁检查 `CastExecutors.resolve != null` 可自动捕获如 `TIME(0)->TIME(3)` 无对应 rule 的 1.3.2 限制（`CastExecutors.java:44-87`）。 |
| **AD-04** | `UpdateColumnType` 固定传 `keepNullability = true`，将类型变更与可空性变更解耦 | `SchemaManager.java:429-437` 在 `keepNullability=true` 时保留原列可空性，防止类型扩宽误触 `assertNullabilityChange`（`SchemaManager.java:602-615`）。 |
| **AD-05** | 忽略 `TapAlterFieldAttributesEvent.dataTypeChange.before`，始终以 Paimon 实时 `TableSchema` 为当前类型唯一事实源 | `HazelcastTargetPdkDataNode.java:948-952` 仅把 `dataTypeChange.after` 覆写为 Paimon 映射后类型，`before` 仍可能为源库类型或 `null`。 |
| **AD-06** | 禁止将上游 `defaultValue`/`defaultChange` 写入 Paimon `DataField.defaultValue`（V1 统一警告跳过） | Paimon 1.3.2 `SchemaEvolutionUtil.java:222-223` 读历史文件缺失列固定返 `null`；`DefaultValueRow` 仅写时替换显式 `null`（`TableWriteImpl.java:186, 206-208`）；`DefaultValueUtils.java:32-60` 遇 SQL 表达式直接抛错；且连接器 `PaimonDmlImageValidator.java:252-255` 拒绝 Deduplicate 表对有默认值的列写显式 `null`。 |
| **AD-07** | 统一在 `PaimonTableKeyRoles` 中保护 6 类受限列（分区键、物理主键、分桶键、`_hash_key` 及源主键依赖、`rowkind.field`、`record-level.time-field`）与 Paimon 系统保留名 | 补齐 Paimon 1.3.2 `SchemaManager.java:419-420` 漏检无主键固定桶 `bucketKeys` 改类型、`SchemaManager.java:699-800` 漏改 `rowkind.field`/`record-level.time-field` 导致 `SchemaValidation.java:195-233` 崩溃，以及 `_hash_key` 字母序排序哈希被源主键重命名/改类型破坏的问题（`PaimonService.java:1673-1675`、`PaimonSyntheticHashKey.java:32-108`）。 |
| **AD-08** | 规划在表级锁内、旧 writer 拆毁之前执行；仅当 `plan.requiresCatalogAlter()` 为真时才执行 `flushTableLocked` + 关闭旧 `PaimonTableWriteContext` + `catalog.alterTable` + 清理派生缓存 | 无操作、重放幂等跳过、仅主键变更警告、`SKIP` 跳过均零扰动（不误关 `KEY_DYNAMIC` 的 RocksDB 索引）；`FAIL` 违例在变更元数据前干净失败并触发 `recordStickyFailure`；需要变更时先提交全部旧 Schema 缓冲行并关闭旧 writer，确保 `DataFileMeta.schemaId` 与行布局严格同源，并依赖 `CachingCatalog.alterTable:207-213` 自动刷新表缓存。 |
| **AD-09** | `incompatibleDdlPolicy` 置于 `spec.json#configOptions.node.properties`（`x-perTable: true`，默认 `FAIL`） | 遵循 `enablePrimaryKeyUpdate` / `enableDeduplicateUpdateAfterCompletenessCheck`（`spec.json:683-728`、`PaimonConfig.java:536-558`）的既有目标节点配置和表级覆盖模式；不在 `spec.json#capabilities` 手工加 DDL 条目，因 `ConnectorFunctions.getCapabilities:195-224` 自动反射注册。 |
| **AD-10** | 不注册 `supportDropFieldFunction` | `HazelcastTargetPdkDataNode.executeDropFieldFunction:984-996` 在 `function == null` 时打警告返回 `false` 不阻断，直接满足不支持删列的边界。 |

---

## 3. Dependency Graph & Parallelization（依赖图与并行机会）

```text
          ┌───────────────┬───────────────┐
          ▼               ▼               ▼
       [T01]           [T02]           [T03]
   策略枚举与配置    异常/计划/键角色   类型兼容矩阵
          │               │               │
          └───────┬───────┴───────┬───────┘
                  ▼               │
           Checkpoint A           │
                  │               │
                  ▼               │
                [T04] ◄───────────┘
         ADD / RENAME 规划器
                  │
                  ▼
                [T05]
        ALTER ATTRIBUTES 规划器
                  │
                  ▼
                [T06]
       TableDdlHost & Executor
                  │
                  ▼
           Checkpoint B
                  │
                  ▼
                [T07]
    PaimonService 接缝 & PaimonConnector 注册
                  │
          ┌───────┴───────┐
          ▼               ▼
        [T08]           [T09]
   真实 Paimon 端到端   5种桶模式 & _hash_key
          │               │
          └───────┬───────┘
                  ▼
           Checkpoint C
                  │
                  ▼
                [T10]
       三语文档更新 & 最终验收
                  │
                  ▼
           Checkpoint D
```

- **可并行任务**：
  - Phase 1：`T01`、`T02`、`T03` 彼此无文件重叠、无编译依赖，可并行实施；
  - Phase 3：`T08` 与 `T09` 在 `T07` 完成后为独立测试类，可并行编写和执行。
- **必须串行任务**：`T04 → T05 → T06 → T07` 共享 `ddl/` 核心契约与 `PaimonService` 接缝，须按序落地。

---

## 4. Task & Checkpoint Summary（阶段与检查点总览）

详细任务定义、验收标准、验证命令及逐任务源码证据见 [todo.md](todo.md)。

| 阶段 | 任务 | 规模 | 对应 Spec AC |
| --- | --- | --- | --- |
| Phase 1：基础模型与配置 | T01 策略枚举与 `spec.json`/`PaimonConfig`；T02 异常/计划/键角色；T03 无损类型兼容矩阵 | M、M、S | AC-02、AC-05、AC-08 |
| **Checkpoint A** | T01–T03 定向单测全绿；现有生产行为零变化 | — | — |
| Phase 2：规划器与执行器 | T04 `ADD`/`RENAME` 规划器；T05 `ALTER ATTRIBUTES` 规划器；T06 `TableDdlHost` & `Executor` | S、S、M | AC-03、AC-04、AC-05、AC-06、AC-07 |
| **Checkpoint B** | `ddl/` 全套单测与变异检验全绿；尚未修改 `PaimonService`/`PaimonConnector` | — | — |
| Phase 3：接线与真实集成 | T07 `PaimonService` & `PaimonConnector` 薄接入；T08 真实本地 Paimon 1.3.2 端到端集成测试；T09 5 种桶模式与 `_hash_key` 回归测试 | M、S、S | AC-01、AC-03~AC-09 |
| **Checkpoint C** | 模块全量常规 `test` 与 `package` 全绿；AC-01~AC-09 均有实测证据 | — | — |
| Phase 4：文档与收尾 | T10 更新三语用户文档并同步 Spec 状态与最终门禁复核 | M | AC-09 |
| **Checkpoint D** | 全部 AC 勾选、`git diff --check` 干净、待评审合并 | — | 全部 |

---

## 5. Verification Commands（统一构建验证命令）

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home
MVN=/Users/conradjam/software/apache-maven-3.9.16/bin/mvn

# 定向测试（TEST <Class1,Class2>）
$MVN -o -B -pl connectors/paimon-plus-connector -am \
  -DskipTests=false -Dtest='<类名>' \
  -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false \
  -Djacoco.skip=true -Dmaven.gitcommitid.skip=true test

# 全量常规回归与打包（PACKAGE）
$MVN -o -B -pl connectors/paimon-plus-connector -am \
  -DskipTests=false -Dtest='*Test,!PaimonSpark35*Test,!PaimonRustFsIntegrationTest' \
  -Djacoco.skip=true -Dmaven.gitcommitid.skip=true package
```

---

## 6. Risks and Mitigations（风险与缓解）

| 风险 | 影响 | 缓解策略 |
| --- | --- | --- |
| Paimon 1.3.2 `disable-explicit-type-casting=false` 放行有损强转 | 高（静默溢出或读表崩溃） | `PaimonTypeEvolutionCompatibility` 强制无损白名单 + `DataTypeCasts`/`CastExecutors` 双门禁，并用真实 Paimon 1.3.2 写入/演进/回读集成测试验证。 |
| 引擎异步位点回调（`flush_offset_callback`）导致 DDL 后崩溃重放 | 高（重复 `ADD`/`RENAME` 卡死任务） | T04/T05 实现受控重放幂等（含多步 `ADD INT`→`ALTER BIGINT` 重放），T08 用真实本地表模拟崩溃重放验证。 |
| 既有 `PaimonService.runTableDdl` 对 `TableNotExistException` 静默返回，对 `action` 异常无条件 sticky-fail | 中（掩盖缺表错误或误伤无操作路径） | T07 新增专用 `executeSchemaEvolution(...)` 接缝：先在锁内读实时表并规划；无操作/`SKIP`/仅警告不拆毁 writer 也不触发 sticky failure；仅真正需要 `alterTable` 时才走 drain → close → alter 链路。 |
| `_hash_key` 源主键列重命名改变字典序排序导致 MD5 全量失配 | 高（UPDATE/DELETE 找不到旧行） | `PaimonTableKeyRoles` 显式识别 `_hash_key` 表（检查物理主键含 `_hash_key` 或 `tapdata.hash-key.encoding-version` 选项）并绑定 `tapTable.primaryKeys(true)` 源主键集合，禁止重命名或改类型，T09 专项覆盖。 |
| Java 8 生产编译约束（`pom.xml:16-19`） | 低（构建失败） | 生产源码严格仅用 Java 8 API，每次检查点运行完整 `package` 验证编译通过。 |
| 工作区中存在根目录 `pom.xml` 和 `scripts/mysql-cdc-types-*.sql` 既有改动 | 中（污染提交历史） | 每次提交仅显式 `git add` 本计划内 `connectors/paimon-plus-connector/` 路径并使用 `-- <paths>` 提交。 |
