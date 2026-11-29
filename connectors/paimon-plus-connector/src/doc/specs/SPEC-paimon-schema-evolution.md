# Spec: Paimon Plus 目标端 Schema Evolution（DDL 变更映射）— V1

> **Spec ID**：`paimon-schema-evolution`\
> **版本**：V1.0（2026-11-29）；**状态**：Implemented & Review-Remediated（已在分支 `feat/paimon-schema-evolution` 完成 T01–T10 及五维度代码审查全部 Critical/Required 修复，全量常规回归 1,405/1,405 通过）\
> **工作分支**：`feat/paimon-schema-evolution`（基于 `develop@44d562a5`）\
> **目标模块**：`tapdata-connectors / connectors/paimon-plus-connector`（严格限定在连接器模块内，不改引擎/PDK）\
> **实施计划**：[plan.md](../../../tasks/schema-evolution/plan.md)；**任务清单**：[todo.md](../../../tasks/schema-evolution/todo.md)

## 0. 规范用语与源码基线

- **必须（MUST）/ 禁止（MUST NOT）/ 应当（SHOULD）/ 可以（MAY）**：按 RFC 2119 解释。
- 本文所有行为判定、限制条件、异常类型与时序契约均逐行核对自以下固定本地源码基线，**禁止**依赖记忆假设：

| 仓库 | 固定版本 / Commit | 用途 |
| --- | --- | --- |
| `apache/paimon` | Tag `release-1.3.2` (`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`) | `SchemaChange`、`SchemaManager`、`SchemaValidation`、`DataTypeCasts`、`CastExecutors`、`SchemaEvolutionUtil`、`Catalog`、`TableWriteImpl` 等 |
| `tapdata`（iengine） | `HEAD` (`65add935fdee7fa6bccb5abfb85555b973d69697`) | `HazelcastTargetPdkDataNode`、`HazelcastTargetPdkBaseNode` 目标端 DDL 分发与位点提交契约 |
| `tapdata-common-lib`（PDK/API） | `HEAD` (`b09e683c27808598c01d85ab53cb29d500956d8f`) | `TapNewFieldEvent`、`TapAlterFieldNameEvent`、`TapAlterFieldAttributesEvent`、`TapField`、`ConnectorFunctions` |
| `tapdata-connectors` | `develop` (`44d562a5003e059123346baadfbeadc33e2c6259`) | `PaimonConnector`、`PaimonService`、`PaimonConfig`、`PaimonDataTypeConverter`、`PaimonTableWriteContext`、`spec.json` |

---

## 1. Objective（目标与确认意图）

### 1.1 背景与要解决的问题

当前 `connectors/paimon-plus-connector` 在 `PaimonConnector.registerCapabilities` 中仅注册了目标端的建表（`CreateTableV2`）、删表（`DropTable`）、清表（`ClearTable`）与建索引（`CreateIndex`），未注册任何字段级 Schema Evolution 能力。上游关系型库（如 MySQL/PostgreSQL）在实时 CDC 同步期间发生加列、改列名或修改列属性时，Paimon 物理表结构无法随之演进，导致新字段数据丢失或后续写入失败。

与此同时，`PaimonService.java` 已达 3,702 行，直接承载 Catalog、微批协调、Spill 生命周期、5 种分桶写入与表级 DDL drain；若将 Schema Evolution 的事件解析、类型兼容性矩阵、键角色保护、重放幂等和策略执行继续堆入 `PaimonService`，将严重劣化可维护性与可测试性。

### 1.2 已确认的产品与工程决策

| 决策项 | 确认结论 |
| --- | --- |
| 支持的 DDL 事件 | **仅支持 3 个目标端字段级事件**：`TapNewFieldEvent`、`TapAlterFieldNameEvent`、`TapAlterFieldAttributesEvent` |
| 删列事件 | **不支持 `TapDropFieldEvent`**（不注册 `supportDropFieldFunction`，由 TapData 引擎按既有未支持能力路径打警告跳过） |
| 主键变更 | **不支持在线修改主键**，无论策略开关为何值，均仅记警告日志并跳过，不阻断任务 |
| 不兼容 DDL 策略开关 | 在 `spec.json` 的**目标节点配置（`node`）**新增 `incompatibleDdlPolicy`（支持 `x-perTable` 单表覆盖），默认值 `FAIL`（报错阻断），可选 `SKIP`（警告跳过） |
| 安全降级与无损跳过 | 新增列 `NOT NULL` 自动放宽为可空；同 Paimon 物理类型或当前 Paimon 变长类型为严格超集（如 `STRING`/`VARCHAR(50)` 收到 `VARCHAR(20)`）视作无变化跳过；收紧非空、默认值、约束/检查等元数据限制始终警告跳过 |
| 物理/路由不兼容变更 | 破坏数据保真或路由一致性的变更（有损/跨族类型强转、重命名或改类型涉及主键/分区键/分桶键/`_hash_key` 源主键/`rowkind.field`/`record-level.time-field`、系统保留列名冲突等）交由 `incompatibleDdlPolicy` 控制（默认 `FAIL`，可选 `SKIP`） |
| 重放幂等性 | 针对异步 `flush_offset_callback` 导致的崩溃重放：`ADD` 目标列已存在且现有类型兼容时幂等跳过（冲突走策略）；`RENAME a -> b` 在 `a` 不存在且 `b` 已存在且类型兼容时按重放已生效警告跳过 |
| 改动与架构边界 | 改动**严格限定在 `connectors/paimon-plus-connector`** 内，不改 `tapdata` 引擎或 PDK；新增独立包 `io.tapdata.connector.paimon.ddl` 分层承载 DDL 规划、校验与执行 |

---

## 2. Tech Stack & Commands（技术栈与构建测试命令）

### 2.1 技术栈

- **语言与编译级别**：Java（`connectors/paimon-plus-connector/pom.xml:16-24`：生产 `<maven.compiler.source/target>8</...>`，测试 `<testRelease>11`，本机构建使用 JDK 17）。
- **核心依赖**：`org.apache.paimon:paimon-core:1.3.2`、`paimon-common:1.3.2`、`paimon-format:1.3.2`、`paimon-s3:1.3.2`；`io.tapdata:tapdata-pdk-api`、`tapdata-pdk-runner`（`provided`）；`junit-jupiter`、`mockito`（`test`）。
- **禁止新增第三方依赖**。

### 2.2 可执行命令

> 注意：本机 `mvn` 可能指向 jenv JDK 11 别名，需显式设置 JDK 17 与 Maven 3.9 二进制路径（与仓库既有 `tasks/spill-owner-isolation/plan.md:36-46` 一致）。

```bash
# 环境准备
export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home
MVN=/Users/conradjam/software/apache-maven-3.9.16/bin/mvn

# 定向单测 / 集成测试
$MVN -o -B -pl connectors/paimon-plus-connector -am \
  -DskipTests=false -Dtest='PaimonTypeEvolutionCompatibilityTest,PaimonSchemaEvolutionPlannerTest' \
  -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false \
  -Djacoco.skip=true -Dmaven.gitcommitid.skip=true test

# 全量常规回归（排除依赖外部 Spark35 / RustFS 的用例）
$MVN -o -B -pl connectors/paimon-plus-connector -am \
  -DskipTests=false -Dtest='*Test,!PaimonSpark35*Test,!PaimonRustFsIntegrationTest' \
  -Djacoco.skip=true -Dmaven.gitcommitid.skip=true test

# 模块完整打包验证
$MVN -o -B -pl connectors/paimon-plus-connector -am \
  -DskipTests=false -Dtest='*Test,!PaimonSpark35*Test,!PaimonRustFsIntegrationTest' \
  -Djacoco.skip=true -Dmaven.gitcommitid.skip=true package

# Diff 空白与格式检查
git diff --check
```

---

## 3. 核心源码证据总览（Paimon 1.3.2 + TapData Engine/PDK + Connector）

### 3.1 TapData 引擎与 PDK 调用契约证据

| 编号 | 源码位置（仓库 / 文件 / 行号） | 核实事实 | 对设计的直接约束 |
| --- | --- | --- | --- |
| **E-TAP-01** | `tapdata`: `HazelcastTargetPdkBaseNode.java#splitDDL2NewBatch` (`L1315-1333`) | 引擎将每个 `TapDDLEvent` 拆分为单元素独立子批，严格插在前后 DML 子批之间顺序下发。 | 连接器不会在同一批次内同时收到混排 DML 与 DDL；但前置 DML 仍留在连接器微批写缓冲中，必须由连接器在 DDL 前主动 drain 并提交。 |
| **E-TAP-02** | `tapdata`: `HazelcastTargetPdkDataNode.java#initDDLHandler` (`L159-177`) | 目标节点对字段级 DDL 仅注册 4 个 handler：`TapNewFieldEvent`、`TapAlterFieldNameEvent`、`TapAlterFieldAttributesEvent`、`TapDropFieldEvent`。 | 与本次仅注册前 3 个能力完全对齐。 |
| **E-TAP-03** | `tapdata`: `HazelcastTargetPdkDataNode.java#executeNewFieldFunction` (`L838-885`) | 调用 `newField` 前，引擎用 `tapTable.getNameFieldMap().get(fieldName).getDataType()` 回写 `newField.setDataType(...)`（`L856`），即已按 `spec.json#dataTypes` 映射为 Paimon 目标类型字符串。 | `TapNewFieldEvent` 中每个 `TapField` 的 `dataType` 可直接交由 `PaimonDataTypeConverter.toPaimonDataType(...)` 解析；若直接单测调用未设 `dataType` 或为空，需做防御性校验。 |
| **E-TAP-04** | `tapdata`: `HazelcastTargetPdkDataNode.java#executeAlterFieldNameFunction` (`L897-937`) | 调用 `alterFieldName` 前更新 `updateConditionFieldsMap` 与 `concurrentWritePartitionMap`；事件仅携带 `ValueChange<String> nameChange`（无字段类型）。 | 重放判定 `a` 不存在且 `b` 已存在时，可尝试从 `connectorContext.getTableMap().get(tableId)` 读取 `b` 的 `TapField` 做额外类型兼容性校验。 |
| **E-TAP-05** | `tapdata`: `HazelcastTargetPdkDataNode.java#executeAlterFieldAttrFunction` (`L939-982`) | 调用 `alterFieldAttributes` 前，引擎仅将 `dataTypeChange.setAfter(...)` 覆写为目标表 `nameFieldMap.get(fieldName).getDataType()`（`L948-952`），**并未保证 `dataTypeChange.getBefore()` 是 Paimon 类型**。 | **禁止**使用 `dataTypeChange.getBefore()` 判定当前类型；必须以 Paimon 实时 `TableSchema` 中的 `DataField.type()` 作为唯一事实源。 |
| **E-TAP-06** | `tapdata`: `HazelcastTargetPdkDataNode.java#executeDropFieldFunction` (`L984-996`) | 当连接器未注册 `DropFieldFunction`（`null == function`）时，引擎记录 `obsLogger.warn("PDK connector paimon-plus does not support DROP_FIELD")` 并返回 `false`，不抛异常。 | 不注册 `supportDropFieldFunction` 即可自然满足“不支持删列且不崩溃”的引擎契约。 |
| **E-TAP-07** | `tapdata`: `HazelcastTargetPdkDataNode.java#writeDDL` (`L810-830`) | 目标端 DDL 方法正常返回后，引擎调用 `invalidateDiscoveredTargetField` 刷新目标字段发现缓存。 | 连接器对 `SKIP` / 警告跳过正常返回时，引擎仍会认为目标模型已推进（详见 §8.4 `SKIP` 后 DML 行为契约）。 |
| **E-TAP-08** | `tapdata`: `HazelcastTargetPdkBaseNode.java#flushSyncProgressMap` (`L2067-2134`) | `paimon-plus` 声明了 `flush_offset_callback`（`spec.json:21`），导致 `offsetCallbackEnable=true`；`L2128`（`if (!offsetCallbackEnable)`）使普通 DDL 事件完成后**不会立即持久化位点**，须等到后续 DML 或心跳触发回调。 | **直接证明重放幂等性为刚需**：DDL 成功提交 Paimon 后若任务在下次位点回调前崩溃，重启必然重放同一 DDL。 |
| **E-TAP-09** | `tapdata-common-lib`: `ConnectorFunctions.java#getCapabilities` (`L155-178, L195-224`) | PDK 通过反射扫描所有非空 `TapFunction` 字段并转蛇形命名生成能力 ID（`new_field_function`、`alter_field_name_function`、`alter_field_attributes_function`）。 | 只需在 `PaimonConnector.registerCapabilities` 注册 3 个方法，**无需**在 `spec.json#capabilities` 手工重复声明；不注册 `supportDropFieldFunction` 即不会对外暴露 `drop_field_function`。 |
| **E-TAP-10** | `tapdata-common-lib`: `TapNewFieldEvent.java` (`L9-39`), `TapAlterFieldNameEvent.java` (`L6-40`), `TapAlterFieldAttributesEvent.java` (`L12-225`), `TapField.java` (`L8-250`) | `TapNewFieldEvent` 含 `List<TapField> newFields`（单次事件可多列）；`TapAlterFieldNameEvent` 含 `ValueChange<String> nameChange`；`TapAlterFieldAttributesEvent` 含 7 个变更字段（`dataTypeChange`、`nullableChange`、`commentChange`、`defaultChange`、`primaryChange`、`checkChange`、`constraintChange`），**不含列位置变更**。 | Planner 必须支持单次 `TapNewFieldEvent` 多列原子提交，以及单次 `TapAlterFieldAttributesEvent` 多属性组合变更的逐项评估与原子提交。 |

### 3.2 Apache Paimon 1.3.2 源码证据（`release-1.3.2@c05f7d1f`）

| 编号 | Paimon 1.3.2 源码位置 | 核实事实 | 对设计的直接约束 |
| --- | --- | --- | --- |
| **E-PM-01** | `paimon-api`: `SchemaChange.java` (`L84-166`) | 提供 `addColumn`、`renameColumn`、`dropColumn`、`updateColumnType(fieldName, newDataType, keepNullability)`、`updateColumnNullability`、`updateColumnComment`、`updateColumnDefaultValue`、`updateColumnPosition`。 | 类型变更统一使用 `updateColumnType(fieldName, targetType, true)`（`keepNullability=true`），将类型变更与可空性变更解耦，避免类型变更意外触发 `NULL -> NOT NULL` 异常。 |
| **E-PM-02** | `paimon-core`: `SchemaManager.java#generateTableSchema` (`L316-372`, `AddColumn`) | `L319-323` 强校验 `Preconditions.checkArgument(addColumn.dataType().isNullable(), "Column %s cannot specify NOT NULL...")`；`L324-325` 分配递增 `highestFieldId`；`L332` 列已存在抛 `Catalog.ColumnAlreadyExistException`；`L334-335` 仅写入 `id/name/type/description`（不含 `defaultValue`）。 | 新增列 **MUST** 强制调用 `dataType.copy(true)` 放宽为 nullable；新增列前先做幂等检查避免重放触发 `ColumnAlreadyExistException`。 |
| **E-PM-03** | `paimon-core`: `SchemaManager.java#generateTableSchema` (`L373-401, L530-538, L699-826`, `RenameColumn`) | `L375` 调用 `assertNotUpdatingPartitionKeys` 禁止重命名分区键；`L382-383` 旧列不存在抛 `ColumnNotExistException`、新列已存在抛 `ColumnAlreadyExistException`；`L390-397` 保留原 `field.id()`（读时按 `fieldId` 映射历史数据）；`L534-537` 与 `L699-800` 会重写 `primaryKeys`、`bucket-key`、`sequence.field`、`fields.<col>.*`，**但未重写 `rowkind.field` 与 `record-level.time-field`**。 | ① Paimon 虽允许原生重命名 PK/`bucket-key`，但 `SchemaValidation`（`L195-206, L227-233`）会因 `rowkind.field`/`record-level.time-field` 未同步更新直接抛 `IllegalArgumentException`；② 结合连接器 `_hash_key` 排序编码风险（见 E-CN-03）及既定路由安全策略，连接器统一禁止重命名分区键、主键、分桶键、`_hash_key` 源主键、`rowkind.field` 与 `record-level.time-field`（按 `incompatibleDdlPolicy` 处理）。 |
| **E-PM-04** | `paimon-core`: `SchemaManager.java#generateTableSchema` (`L417-459`, `UpdateColumnType`) | `L419-420` 严格禁止更新**分区键**与**主键**类型（`UnsupportedOperationException`）；**但未校验无主键固定桶表的 `bucketKeys()`**！`L438-447` 同时要求 `DataTypeCasts.supportsCast(sourceRootType, targetRootType, !disableExplicitTypeCasting) && CastExecutors.resolve(sourceRootType, targetRootType) != null`。 | 连接器必须在前置校验中补充保护 `bucketKeys()`、`_hash_key` 源主键、`rowkind.field`（必须为字符类型）及 `record-level.time-field`（必须为 `INT`/`BIGINT`/`TIMESTAMP`/`TIMESTAMP_LTZ`）。 |
| **E-PM-05** | `paimon-api`: `CoreOptions.java` (`L1889-1903`) + `SchemaManager.java` (`L278-292`) | `DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL`（`alter-column-null-to-not-null.disabled`）**默认为 `true`**；`DISABLE_EXPLICIT_TYPE_CASTING`（`disable-explicit-type-casting`）**默认为 `false`**！ | ① 默认禁止 `NULL -> NOT NULL`，与“收紧非空警告跳过”完全一致；② **重大陷阱**：因 `disable-explicit-type-casting` 默认 `false`，Paimon 原生会放行 `BIGINT -> INT`、`STRING -> INT`、`DECIMAL` 缩窄、`VARCHAR` 截断等危险强转！因此不能只靠 `Catalog.alterTable` 报错，必须在连接器内实现无损类型兼容性白名单。 |
| **E-PM-06** | `paimon-api`: `DataTypeCasts.java` (`L75-178, L221-243`) + `paimon-common`: `CastExecutors.java` (`L44-87`) + `NumericPrimitiveCastRule.java` (`L44-57`) + `StringToNumericPrimitiveCastRule.java` (`L44-60`) + `DecimalUtils.java` (`L97-99`) + `Decimal.java` (`L182-193`) + `TimestampToTimestampCastRule.java` (`L51-77`) + `BinaryStringUtils.java` (`L360-385`) | ① `DataTypeCasts` 仅按 `DataTypeRoot` 判断，连隐式规则都放行了 `TIMESTAMP -> DATE`、`DECIMAL -> FLOAT`、`DECIMAL(18,4) -> DECIMAL(10,2)`；② 读时强转：`NumericPrimitiveCastRule` 调用 `Number::intValue` 静默溢出；`StringToNumericPrimitiveCastRule` 遇到非数字字符串抛 `NumberFormatException` 令读表崩溃；`Decimal.fromBigDecimal` 执行 `HALF_UP` 舍入且精度溢出返回 `null`；`BinaryStringUtils.toCharacterString`/`toBinaryString` 超长静默截断、`CHAR` 补空格；`TimestampToTimestampCastRule` 精度变小直接截断。 | 为 §5.2 精确无损类型演进矩阵提供逐条物理证据。特别证明：`VARCHAR(50) -> VARCHAR(20)` 或 `STRING -> VARCHAR(20)` 若下发 `UpdateColumnType` 会在读时静默截断历史超长行，故必须视作超集无操作跳过！ |
| **E-PM-07** | `paimon-core`: `SchemaManager.java#generateTableSchema` (`L460-490, L602-615`, `UpdateColumnNullability`) | `newNullability == true`（`NOT NULL -> NULL`）禁止修改主键列（`assertNotUpdatingPrimaryKeys`，`L462-465`），允许非主键列；`newNullability == false`（`NULL -> NOT NULL`）在默认 `disableNullToNotNull=true` 下抛 `UnsupportedOperationException`。 | 放宽非主键列可空性（`false -> true`）映射为 `UpdateColumnNullability(col, true)`；收紧可空性（`true -> false`）或放宽主键列可空性均归为元数据/主键限制，始终警告跳过。 |
| **E-PM-08** | `paimon-core`: `SchemaManager.java#generateTableSchema` (`L491-503`, `UpdateColumnComment`) | 直接更新 `DataField.description()`，无主键/分区键限制。 | 对任意已存在列（含主键/分区键列）均可安全映射 `UpdateColumnComment`。 |
| **E-PM-09** | `paimon-core`: `SchemaManager.java` (`L508-522`), `SchemaEvolutionUtil.java` (`L214-240`), `TableWriteImpl.java` (`L90, L185-186, L206-208`), `paimon-common`: `DefaultValueUtils.java` (`L32-60`) | ① `SchemaEvolutionUtil` 读取历史文件缺失列时固定返回 `row -> null`（`L222-223`），**不会**回填 `defaultValue`；② `DefaultValueRow` 仅在写时把显式 `null` 替换为默认值（`TableWriteImpl:186`）；③ `DefaultValueUtils.validateDefaultValue` 仅接受可被 `CastExecutors.resolve(STRING, dataType)` 解析的字面量，遇到 `CURRENT_TIMESTAMP`、`now()` 等 SQL 表达式直接抛 `RuntimeException`；④ 连接器 `PaimonDmlImageValidator.java` (`L252-255`) 明确**拒绝**带 `defaultValue` 的列在 Deduplicate `UPDATE_AFTER` 中写入显式 `null`。 | **关键结论**：V1 禁止将上游 `defaultChange` / `TapField.defaultValue` 写入 Paimon `DataField.defaultValue`，一律按不支持的元数据变更记录警告并跳过，避免破坏 Deduplicate 显式 `NULL` 更新语义或因 SQL 表达式导致 `alterTable` 崩溃。 |
| **E-PM-10** | `paimon-core`: `SchemaValidation.java#validateTableSchema` (`L100-244`), `paimon-api`: `SpecialFields.java` (`L63-97`) | `SchemaManager.commit`（`L1024-1029`）每次写入 `schema-<id>` 前均调用 `SchemaValidation.validateTableSchema` 和 `fileIO.tryToWriteAtomic`；其中 `L165-178` 禁止任何列名为 `SYSTEM_FIELD_NAMES`（`_SEQUENCE_NUMBER`、`_VALUE_KIND`、`_LEVEL`、`rowkind`、`_ROW_ID`）或以 `_KEY_` 开头；`L195-217` 校验 `record-level.time-field` 存在且类型为 `INT`/`BIGINT`/`TIMESTAMP`/`TIMESTAMP_LTZ`；`L227-233` 校验 `rowkind.field` 存在。 | 新增列与重命名目标名必须前置校验系统保留名与 `_KEY_` 前缀及连接器保留名 `_hash_key`；`SchemaManager.commitChanges` 内置 CAS 重试循环保证单表 schema 文件原子演进。 |
| **E-PM-11** | `paimon-core`: `CatalogFactory.java` (`L70-75`), `CachingCatalog.java` (`L207-213`), `AbstractCatalog.java` (`L448-463`), `FileSystemCatalog.java` (`L170-181`) | `CatalogFactory.createCatalog` 默认包装 `CachingCatalog`；`CachingCatalog.alterTable` 在 `super.alterTable` 成功后立即调用 `invalidateTable(identifier)` 清理所有分支表缓存；`FileSystemCatalog.alterTableImpl` 在目录锁内调用 `schemaManager.commitChanges(changes)`。 | 调用 `catalog.alterTable(identifier, changes, false)` 后，Paimon Catalog 自身缓存已自动失效；连接器只需关闭旧 `PaimonTableWriteContext` 并清理连接器侧派生缓存，下一次 DML 通过 `catalog.getTable` 即可获取新 `TableSchema`。 |

### 3.3 现有 `paimon-plus-connector` 源码证据

| 编号 | 连接器源码位置 | 核实事实 | 对设计的直接约束 |
| --- | --- | --- | --- |
| **E-CN-01** | `PaimonService.java#runTableDdl` (`L987-1053`) | 已有表级 DDL drain 通道：进入 `enterIngress("DDL")` → `throwIfStickyWriteFailure()` → 获取表锁 `commitLocks` → 标记 `drainingTables` → `flushTableLocked(..., false)` 提交全部缓冲 DML → 移除并关闭旧 `PaimonTableWriteContext` → 执行 `action` → `finally` 清理 `computeHashKey`/`primaryKeyMap`、`microBatchCoordinator.clearWriterDerivedStateAfterDdl`、`dynamicSourceIngressGuards` → 锁外执行 `executeCallbacks(ready, false)`。 | **核心复用接缝**，但需注意两点差异：① `runTableDdl:1011-1012` 在无本地 Context 且表不存在时静默 `return`（适合 `dropTable`/`clearTable`，但对 `alterTable` 必须显式区分表不存在策略）；② `runTableDdl:1029-1031` 对 `action` 内任何异常都会调用 `recordStickyFailure`，因此纯无操作/跳过分支必须在 drain 之前或在不关闭 writer 的轻量读取路径上短路返回，避免无谓拆毁活跃 writer。 |
| **E-CN-02** | `PaimonDataTypeConverter.java#toPaimonDataType` (`L30-91, L441-471`) + `spec.json#dataTypes` (`L933-1074`) | 将 `TapField.dataType` 解析为 Paimon `DataType`：原生支持 `BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`/`INTEGER`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL(p,s)`、`DATE`、`TIME(0..3)`、`TIMESTAMP(0..6)`、`TIMESTAMP_LTZ(0..6)`、`BINARY(n)`、`VARBINARY(n)`、`BYTES`、`CHAR(n)`、`VARCHAR(n)`、`STRING`；复合类型（`ARRAY`/`MAP`/`ROW`/`MULTISET`/`VARIANT`）与未知类型统一落为 `STRING`（与 `PaimonConnector.registerCodecs:219-240` JSON 序列化一致）。 | Schema Evolution **MUST** 复用 `PaimonDataTypeConverter.toPaimonDataType`，确保建表与演进的类型契约 100% 同源，禁止另写第二套字符串解析逻辑。 |
| **E-CN-03** | `PaimonService.java` (`L93, L104-106, L731-746, L1663-1699, L2197-2221`) + `PaimonSyntheticHashKey.java` (`L22-108`) | 当 `hashKey=true` 且源主键数 `> 5` 时，物理主键为 `_hash_key VARCHAR(32)`，表选项含 `tapdata.hash-key.encoding-version=2`；`cacheSourceDerivedState` 将源主键名**按字典序排序**（`L1673-1675`）后送入 `PaimonSyntheticHashKey.encode` 按类型标签（`'s'`/`'n'`/`'b'`/`'t'`/`'i'`）计算 MD5。 | 若对 `_hash_key` 表的任一源主键列执行重命名（可能改变字母排序位置）或跨族改类型（改变类型标签），都会使新旧行 MD5 彻底失配！因此 `_hash_key` 的源主键列必须与物理主键同等保护。 |
| **E-CN-04** | `PaimonWriteSemanticContractResolver.java` (`L80-155`) + `PaimonDmlImageValidator.java` (`L166-296`) | `PaimonWriteSemanticContract` 绑定了 writer 创建时的 `RowType`、`targetFields`、`nonNullTargetFields`、`defaultedTargetFields`、`rowKindField`、`rowKindFieldIndex`；`rowkind.field` 必须为字符类型且不能为主键/分区键/`sequence.field`。 | DDL 变更成功后关闭旧 `PaimonTableWriteContext`，下次 DML 自动重新 `resolve` 新契约与 `RowType`；DDL 规划阶段必须禁止将 `rowkind.field` 重命名或改为非字符类型。 |
| **E-CN-05** | `PaimonConnector.java#onStart` (`L72-92`) + `PaimonConfig.java` (`L304-558, L732-790`) + `spec.json#node` (`L207-730`) | `PaimonConnector.onStart` 先加载 `connectionConfig`，再加载 `nodeConfig` 并调用 `paimonConfig.setTableConfig(connectionContext.getTableNodeConfig())`；表级覆盖配置通过 `getTableConfigValue(tableName, key, defaultVal)` 读取；`PaimonService.initializeCatalog` 启动时调用 `config.validate()`。 | 新增节点配置 `incompatibleDdlPolicy` 直接遵循与 `enablePrimaryKeyUpdate`、`enableDeduplicateUpdateAfterCompletenessCheck` 相同的 `node.properties` + `x-perTable: true` + `getTableConfigValue` + `validate()` 模式。 |

---

## 4. Architecture & Project Structure（包结构与模块化架构）

为避免继续向 3,702 行的 `PaimonService.java` 堆叠业务规则，Schema Evolution 采用**独立子包 + 规划/校验/执行分离**架构：

```mermaid
flowchart TD
    Engine["TapData Engine (HazelcastTargetPdkDataNode)"]
    Conn["PaimonConnector (注册 3 个 PDK 回调)"]
    Exec["ddl.PaimonSchemaEvolutionExecutor (流程编排与告警输出)"]
    Planner["ddl.PaimonSchemaEvolutionPlanner (纯函数规则映射与重放幂等)"]
    Compat["ddl.PaimonTypeEvolutionCompatibility (Paimon 1.3.2 无损类型矩阵)"]
    Roles["ddl.PaimonTableKeyRoles (主键/分区/分桶/_hash_key/特殊列角色)"]
    Conv["schema.PaimonDataTypeConverter (已有类型转换单一事实源)"]
    Host["ddl.PaimonTableDdlHost (窄接口)"]
    Svc["service.PaimonService (表级锁/drain/关闭旧Writer/缓存失效)"]
    Cat["Paimon 1.3.2 Catalog.alterTable -> SchemaManager.commitChanges"]

    Engine --> Conn
    Conn --> Exec
    Exec --> Host
    Host -.实现.-> Svc
    Exec --> Planner
    Planner --> Roles
    Planner --> Compat
    Planner --> Conv
    Svc --> Cat
```

### 4.1 文件布局与职责边界

| 目录 / 文件 | 状态 | 职责（单文件控制在合理规模，职责单一） |
| --- | --- | --- |
| `src/main/java/io/tapdata/connector/paimon/config/PaimonIncompatibleDdlPolicy.java` | **新增** | 策略枚举 `FAIL` / `SKIP` 及严格解析与校验工具方法（大小写不敏感、拒绝非法字符串）。 |
| `src/main/java/io/tapdata/connector/paimon/config/PaimonConfig.java` | **微调** | 增加 `incompatibleDdlPolicy` 字段（默认 `"FAIL"`）、`getIncompatibleDdlPolicy(String tableName)`（支持 `x-perTable`）及 `validateIncompatibleDdlPolicy()`。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonSchemaEvolutionException.java` | **新增** | 继承 `IllegalStateException`（因既有 `PaimonFatalWriteException` 为 `final`），携带结构化 `reasonCode`、`tableKey`、`fieldName` 与原因说明（绝不包含行数据）。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonTableKeyRoles.java` | **新增** | 从 Paimon 实时 `TableSchema` + 源 `TapTable`/配置提取受保护列集合：物理主键、分区键、分桶键、`_hash_key` 及源主键依赖、`rowkind.field`、`sequence.field`、`record-level.time-field`、系统保留名判断。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonTypeEvolutionCompatibility.java` | **新增** | 纯函数类型兼容性分析器，输出 `IDENTICAL` / `SUPERSET_NOOP` / `COMPATIBLE_WIDEN` / `INCOMPATIBLE`，叠加 Paimon 1.3.2 `DataTypeCasts` + `CastExecutors` 与无损边界规则。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonSchemaEvolutionPlan.java` | **新增** | 不可变执行计划：`List<SchemaChange>`、`List<DdlWarning>`、`List<DdlViolation>`、`requiresCatalogAlter()`。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonSchemaEvolutionPlanner.java` | **新增** | 纯函数规划器，将 3 类 TapData DDL 事件 + 实时 `TableSchema` + `PaimonTableKeyRoles` + `PaimonIncompatibleDdlPolicy` 映射为 `PaimonSchemaEvolutionPlan`（零 IO、100% 可单测）。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonTableDdlHost.java` | **新增** | 窄宿主接口，封装表级生命周期操作：读取实时 `FileStoreTable`、在表级锁下规划并在需要时执行 drain + 关闭 writer + `catalog.alterTable` + 清理派生缓存。 |
| `src/main/java/io/tapdata/connector/paimon/ddl/PaimonSchemaEvolutionExecutor.java` | **新增** | 编排 3 个入口方法（`executeNewField`、`executeAlterFieldName`、`executeAlterFieldAttributes`），处理参数校验、调用 `PaimonTableDdlHost`、输出告警日志、在 `FAIL` 下抛 `PaimonSchemaEvolutionException`。 |
| `src/main/java/io/tapdata/connector/paimon/service/PaimonService.java` | **微调** | 实现 `PaimonTableDdlHost`（复用既有 `commitLocks`、`drainingTables`、`flushTableLocked`、`tableWriteContexts`、`invalidateTableDerivedCaches`、`microBatchCoordinator`），新增约 ~50 行薄桥接，**不写任何 DDL 映射/类型规则**。 |
| `src/main/java/io/tapdata/connector/paimon/PaimonConnector.java` | **微调** | 在 `registerCapabilities` 注册 `supportNewFieldFunction`、`supportAlterFieldNameFunction`、`supportAlterFieldAttributesFunction`（**不注册** `supportDropFieldFunction`），并薄委托给 `paimonService.schemaEvolutionExecutor()`。 |
| `src/main/resources/spec.json` | **微调** | 在 `configOptions.node.properties` 新增 `incompatibleDdlPolicy` 及 `en_US` / `zh_CN` / `zh_TW` 词条。 |
| `src/main/resources/docs/paimon_{en_US,zh_CN,zh_TW}.md` | **微调** | 补充目标端 Schema Evolution 支持范围、`incompatibleDdlPolicy` 说明与限制文档。 |
| `src/test/java/io/tapdata/connector/paimon/ddl/*Test.java` | **新增** | 对应单元测试、配置测试与真实本地 Paimon 1.3.2 端到端集成测试（详见 §7）。 |

---

## 5. Detailed Behavioral Specification（详细行为规范）

### 5.1 配置规范：`spec.json` 目标节点开关 `incompatibleDdlPolicy`

在 `spec.json` 的 `configOptions.node.properties`（`x-tableConfigScope: ["target"]`）新增：

```json
"incompatibleDdlPolicy": {
  "type": "string",
  "title": "${incompatibleDdlPolicy}",
  "x-decorator": "FormItem",
  "x-decorator-props": {
    "tooltip": "${incompatibleDdlPolicy_description}"
  },
  "x-component": "Select",
  "enum": [
    {
      "label": "${incompatibleDdlPolicy_fail}",
      "value": "FAIL"
    },
    {
      "label": "${incompatibleDdlPolicy_skip}",
      "value": "SKIP"
    }
  ],
  "default": "FAIL",
  "x-index": 160,
  "x-perTable": true,
  "x-reactions": [
    {
      "dependencies": ["$inputs"],
      "fulfill": {
        "state": {
          "display": "{{$deps[0].length > 0 ? \"visible\":\"hidden\"}}"
        }
      }
    }
  ]
}
```

- **解析规则**：`null` 或空白按默认 `FAIL`；`"FAIL"`/`"SKIP"` 忽略大小写匹配；其他任意非法值在 `PaimonConfig.validate()` 阶段抛出 `IllegalArgumentException`（同时校验节点级和 `tableConfig` 单表覆盖值）。
- **生效范围**：仅影响被归类为 **INCOMPATIBLE（物理/路由/结构不兼容）** 的变更；对于**始终警告跳过**的元数据/主键变更，无论选择 `FAIL` 还是 `SKIP`，均只打警告跳过。

---

### 5.2 类型演进兼容性矩阵（`PaimonTypeEvolutionCompatibility`）

设当前 Paimon 列的实时类型为 `current`（忽略可空性比较），经 `PaimonDataTypeConverter.toPaimonDataType` 解析后的目标类型为 `target`，且读取目标表实时 `TableSchema.options()` 中的 `disableExplicit = CoreOptions.fromMap(schema.options()).disableExplicitTypeCasting()`（证据 E-PM-05）。

#### 判定结果四分类

1. **`IDENTICAL`**：`current.copy(true).equals(target.copy(true))` → **静默无操作跳过**（不发 `alterTable`）。
2. **`SUPERSET_NOOP`**：当前 Paimon 变长物理类型已严格覆盖目标类型，下发 `alterTable` 反而会引发读时截断（证据 E-PM-06 `BinaryStringUtils.java:360-385`）→ **记 INFO/WARN 日志并跳过**（保持原宽类型）：
   - `VARCHAR(n1)`（含 `STRING` 即 `VARCHAR(Integer.MAX_VALUE)`）→ `VARCHAR(n2)`，当 `n2 < n1`；
   - `VARBINARY(n1)`（含 `BYTES` 即 `VARBINARY(Integer.MAX_VALUE)`）→ `VARBINARY(n2)`，当 `n2 < n1`。
   - **注意**：`CHAR(n)` / `BINARY(n)` 为定长补齐类型（`BinaryStringUtils.java:365-369, 379-380`），不构成透明超集，因此 `CHAR(n1) -> CHAR(n2)` 或 `VARCHAR -> CHAR` **不**进入 `SUPERSET_NOOP`。
3. **`COMPATIBLE_WIDEN`**：同时满足 **(a) 下表无损扩宽白名单** 且 **(b) Paimon 1.3.2 门禁** `DataTypeCasts.supportsCast(current.copy(true), target.copy(true), !disableExplicit) && CastExecutors.resolve(current.copy(true), target.copy(true)) != null`（证据 E-PM-04）→ **下发 `SchemaChange.updateColumnType(fieldName, target.copy(current.isNullable()), true)`**：

| 源 Paimon 类型 (`current`) | 允许无损扩宽的目标类型 (`target`) | 条件 | Paimon 1.3.2 依据 |
| --- | --- | --- | --- |
| `TINYINT` | `SMALLINT`、`INT`、`BIGINT` | 无条件 | `DataTypeCasts:120-139`（隐式）+ `NumericPrimitiveCastRule` |
| `SMALLINT` | `INT`、`BIGINT` | 无条件 | `DataTypeCasts:127-139`（隐式）+ `NumericPrimitiveCastRule` |
| `INT` | `BIGINT` | 无条件 | `DataTypeCasts:134-139`（隐式）+ `NumericPrimitiveCastRule` |
| `FLOAT` | `DOUBLE` | 无条件 | `DataTypeCasts:148-153`（隐式）+ `NumericPrimitiveCastRule` |
| `TINYINT` / `SMALLINT` / `INT` / `BIGINT` | `DECIMAL(p, s)` | `p - s >= maxIntDigits`（`TINYINT:3`, `SMALLINT:5`, `INT:10`, `BIGINT:19`）且 `1 <= p <= 38, 0 <= s <= p` | `DataTypeCasts:107-111`（隐式）+ `NumericPrimitiveToDecimalCastRule`；检查整数位防止 `Decimal.fromBigDecimal:184-186` 返回 `null` |
| `TINYINT` / `SMALLINT` / `INT` | `DOUBLE` | 无条件（IEEE-754 双精度 53 位尾数可精确表示全部 32 位整数；**禁止** `BIGINT -> DOUBLE` 因 >2^53 丢失精度） | `DataTypeCasts:148-153` + `NumericPrimitiveCastRule` |
| `DECIMAL(p1, s1)` | `DECIMAL(p2, s2)` | `s2 >= s1` 且 `(p2 - s2) >= (p1 - s1)`（整数位与小数位均不缩窄） | `DecimalToDecimalCastRule:41-46` + `Decimal.fromBigDecimal:182-186` |
| `CHAR(n1)` | `VARCHAR(n2)` / `STRING` | `n2 >= n1`（含 `STRING`） | `DataTypeCasts:81-85`（隐式）+ `BinaryStringUtils:360-371`（不补齐不截断） |
| `VARCHAR(n1)` | `VARCHAR(n2)` / `STRING` | `n2 > n1`（含 `STRING`） | `DataTypeCasts:81-85`（隐式）+ `BinaryStringUtils:360-371` |
| `BINARY(n1)` | `VARBINARY(n2)` / `BYTES` | `n2 >= n1`（含 `BYTES`） | `DataTypeCasts:100-105`（隐式）+ `BinaryStringUtils:373-385` |
| `VARBINARY(n1)` | `VARBINARY(n2)` / `BYTES` | `n2 > n1`（含 `BYTES`） | `DataTypeCasts:100-105`（隐式）+ `BinaryStringUtils:373-385` |
| `TIME(p1)` | `TIME(p2)` | `0 <= p1 < p2 <= 3`（注：仅在 `CastExecutors.resolve` 非空时放行，若 1.3.2 无 `TimeToTimeCastRule` 则自动被门禁 (b) 拦下！） | `CastExecutors.java:44-87`（**核查注**：1.3.2 仅注册了 `TimestampToTimestampCastRule`，未注册 `TimeToTimeCastRule`，门禁 (b) 会精准识别并返回 `INCOMPATIBLE` 而不会把非法变更发到 `SchemaManager`！） |
| `TIMESTAMP(p1)` | `TIMESTAMP(p2)` | `0 <= p1 < p2 <= 6` | `TimestampToTimestampCastRule.java:51-77`（`inputPrecision <= targetPrecision` 无截断） |
| `TIMESTAMP_LTZ(p1)` | `TIMESTAMP_LTZ(p2)` | `0 <= p1 < p2 <= 6` | `TimestampToTimestampCastRule.java:51-77` |
| 标量原语（`BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL`、`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMP_LTZ`） | `STRING`（即 `VARCHAR(MAX_LENGTH)`） | 仅当 `!disableExplicit` 时允许（`DataTypeCasts:83` 为显式转换，且目标须为无上限 `STRING`，避免定长 `VARCHAR(n)` 截断格式化文本） | `DataTypeCasts:81-85` + `CastExecutors:56-61`（`Numeric/Boolean/Date/Time/TimestampToStringCastRule`） |

> **源码核查亮点**：阅读 `CastExecutors.java:44-87` 确认 Paimon 1.3.2 **没有** `TimeToTimeCastRule`（且没有 `BinaryToString` 的反向无损保证）！同时调用 Paimon 原生 `DataTypeCasts.supportsCast` 与 `CastExecutors.resolve != null` 作为第二道门禁，可以 100% 保证“白名单放行的任何变更都不会被 `SchemaManager.java:438-447` 拒绝”。

4. **`INCOMPATIBLE`**：以上三种均不满足的所有变更（例如 `BIGINT -> INT`、`DOUBLE -> FLOAT`、`STRING -> INT`、`INT -> DATE`、`DECIMAL(18,4) -> DECIMAL(10,2)`、`TIMESTAMP(6) -> TIMESTAMP(3)`、`TIMESTAMP -> DATE`、`CHAR(10) -> CHAR(20)`、`VARCHAR -> CHAR`、`BINARY -> STRING`、`disableExplicit=true` 时的 `INT -> STRING` 等）→ 交由 `incompatibleDdlPolicy` 处理（`FAIL` 抛 `PaimonSchemaEvolutionException`；`SKIP` 记录警告并跳过）。

#### 重放兼容辅助判断 `isExistingCompatibleWithReplay(DataType existingType, DataType replayedType, boolean disableExplicit)`

用于崩溃重放场景（如表曾依次执行 `ADD c INT` → `ALTER c BIGINT` 后在位点落盘前重启，先重放 `ADD c INT`）：
- 若 `analyze(replayedType, existingType, disableExplicit)` 返回 `IDENTICAL` 或 `COMPATIBLE_WIDEN`（即当前表列类型与重放目标等价，或是重放目标的无损扩宽结果；注意不可放行 `SUPERSET_NOOP`，因 `analyze(replayed, existing) == SUPERSET_NOOP` 意味着现有列反而比请求类型更窄），判定为**兼容重放 → 幂等跳过**；
- 否则判定为**类型冲突 → `INCOMPATIBLE`（按策略 `FAIL` / `SKIP`）**。

---

### 5.3 三类事件逐项映射与边界规则

#### 5.3.1 `TapNewFieldEvent`（新增列）

输入：`tableId`、`List<TapField> newFields`（证据 E-TAP-03, E-TAP-10）。

1. **空事件防护**：若 `newFields == null || newFields.isEmpty()`，记录 DEBUG 日志直接返回（不触发 drain）。
2. **表不存在处理**：若目标 Paimon 表在 Catalog 中不存在（`TableNotExistException`），归为 `TABLE_NOT_EXISTS` 违例（`FAIL` 抛 `PaimonSchemaEvolutionException`；`SKIP` 记警告跳过）。
3. **逐列规划（保持 `newFields` 顺序，并维护本次计划内已规划列名集合防同事件重复）**：
   - **列名合法性校验**：
     - 列名为空/空白 → `INVALID_FIELD_NAME`（走策略）；
     - 命中 Paimon 系统保留名（`SpecialFields.isSystemField(name)`，即 `_KEY_*` 及 `_SEQUENCE_NUMBER`/`_VALUE_KIND`/`_LEVEL`/`rowkind`/`_ROW_ID`，证据 E-PM-10）或连接器保留名 `_hash_key`（证据 E-CN-03）→ `RESERVED_FIELD_NAME`（走策略）。
   - **目标类型解析**：调用 `PaimonDataTypeConverter.toPaimonDataType(tapField)`（证据 E-CN-02）；若抛出 `PaimonFatalWriteException`（非法类型表达式）→ `INVALID_DATA_TYPE`（走策略）。
   - **强制放宽可空性**：因 Paimon 1.3.2 `SchemaManager.java:319-323` 强制 `addColumn.dataType().isNullable()`（证据 E-PM-02），无论 `tapField.getNullable()` 为何值，均执行 `DataType nullableType = targetType.copy(true)`；若 `Boolean.FALSE.equals(tapField.getNullable())`，记录一条 `WARN` 级别 `DdlWarning` 说明已自动放宽为可空。
   - **不支持的元数据提示（始终警告跳过，不阻断）**：
     - 若 `Boolean.TRUE.equals(tapField.getPrimaryKey())` 或 `tapField.getPrimaryKeyPos() != null && tapField.getPrimaryKeyPos() > 0` → 记录 `WARN`（新增列不支持成为主键，仅作为普通可空列添加）；
     - 若 `tapField.getDefaultValue() != null` → 记录 `WARN`（Paimon 1.3.2 不回填历史文件且与 Deduplicate 显式 NULL 校验冲突，证据 E-PM-09，忽略默认值）。
   - **已存在列重放幂等检查**：
     - 若 live `TableSchema`（或同事件前序项）已存在同名列 `existingField`：
       - 若 `isExistingCompatibleWithReplay(existingField.type(), nullableType, disableExplicit)` 为 `true` → 记录 `INFO`/`WARN` 幂等跳过（不生成 `AddColumn`）；
       - 否则 → 记录 `ADD_COLUMN_TYPE_CONFLICT` 违例（`FAIL` 阻断；`SKIP` 警告跳过）。
   - **生成变更**：`SchemaChange.addColumn(fieldName, nullableType, tapField.getComment())`（`move = null`，追加到表尾，避免依赖可能缺失或漂移的参照列而触发 `SchemaManager.java:351` `ColumnNotExistException`）。
4. **原子性与执行**：
   - 若策略为 `FAIL` 且任意一列产生违例：整批 `TapNewFieldEvent` 立即失败，不执行任何 `AddColumn`；
   - 若最终 `changes` 非空：通过 `PaimonTableDdlHost` 完成 drain → 关闭旧 writer → 单次 `catalog.alterTable(identifier, changes, false)` 提交全部新增列。

#### 5.3.2 `TapAlterFieldNameEvent`（列重命名）

输入：`tableId`、`ValueChange<String> nameChange`（`before` = 旧列名，`after` = 新列名；证据 E-TAP-04, E-TAP-10）。

1. **空/同义变更防护**：
   - `nameChange == null` 或 `before`/`after` 任一为空白 → `INVALID_RENAME_EVENT`（走策略）；
   - `before.equals(after)` → 静默无操作跳过（不触发 drain）。
2. **新列名保留字校验**：若 `after` 命中 `SpecialFields.isSystemField(after)` 或 `"_hash_key"` → `RESERVED_FIELD_NAME`（走策略）。
3. **目标表列存在性分枝（受控重放幂等）**：
   - 查 live `TableSchema` 中 `oldField`（名=`before`）与 `newField`（名=`after`）：
   - **分支 A：`oldField != null && newField == null`（标准重命名）**：
     - **受保护键角色拦截（证据 E-PM-03, E-PM-04, E-CN-03, E-CN-04）**：检查 `PaimonTableKeyRoles.cannotRenameReason(before)`：
       - `before` 是 Paimon 分区键（`partitionKeys`）→ `RENAME_PARTITION_KEY_UNSUPPORTED`；
       - `before` 是 Paimon 物理主键（`primaryKeys`）→ `RENAME_PRIMARY_KEY_UNSUPPORTED`；
       - `before` 是 Paimon 分桶键（`bucketKeys`）→ `RENAME_BUCKET_KEY_UNSUPPORTED`；
       - `before` 是 `_hash_key` 表的源主键列或 `_hash_key` 本身 → `RENAME_HASH_KEY_SOURCE_UNSUPPORTED`；
       - `before` 是 `rowkind.field` 或 `record-level.time-field` → `RENAME_SPECIAL_OPTION_FIELD_UNSUPPORTED`（防止 `SchemaValidation.java:195-206, 227-233` 崩溃）。
       - 命中任意一条均归为 `INCOMPATIBLE`（`FAIL` 抛异常；`SKIP` 警告跳过）。
     - 通过检查 → 生成 `SchemaChange.renameColumn(before, after)`。
   - **分支 B：`oldField == null && newField != null`（疑似重放已生效）**：
     - 若从 `connectorContext.getTableMap().get(tableId)` 可查到 `TapField(after)` 且其 `dataType` 非空：解析 `targetType = PaimonDataTypeConverter.toPaimonDataType(tapField)`，调用 `isExistingCompatibleWithReplay(newField.type(), targetType, disableExplicit)`：
       - 兼容 → 记录 `WARN`（明确注明按重放已生效幂等跳过，列出 `before`/`after`）并返回无操作；
       - 不兼容 → 记录 `RENAME_REPLAY_TYPE_CONFLICT`（走策略 `FAIL` / `SKIP`）。
     - 若 `TapTable` 无 `after` 字段类型元数据 → 记录 `WARN` 按重放已生效幂等跳过。
   - **分支 C：`oldField != null && newField != null`（目标列名已存在冲突）** → `RENAME_TARGET_ALREADY_EXISTS`（走策略 `FAIL` / `SKIP`）。
   - **分支 D：`oldField == null && newField == null`（源列与目标列均不存在）** → `RENAME_SOURCE_NOT_FOUND`（走策略 `FAIL` / `SKIP`）。

#### 5.3.3 `TapAlterFieldAttributesEvent`（修改列属性）

输入：`tableId`、`fieldName` 与 7 个 `ValueChange` 属性（证据 E-TAP-05, E-TAP-10）。

1. **基础校验**：`fieldName` 为空/空白 → `INVALID_FIELD_NAME`（走策略）；若 7 个 `ValueChange` 全部为 `null` → 静默无操作返回。
2. **仅主键变更快速提示**：若仅有 `primaryChange != null` 且其余 6 个变更均为 `null` → 记录 `WARN`（“Paimon 1.3.2 不支持在线主键变更，已忽略”）直接返回，**不触发 writer drain**。
3. **查找目标列**：在 live `TableSchema` 查找 `currentField`（名=`fieldName`）；若不存在 → `ALTER_FIELD_NOT_FOUND`（走策略 `FAIL` / `SKIP`）。
4. **逐属性评估（固定确定性顺序，支持单事件复合属性）**：
   - **(1) `primaryChange`（始终警告跳过，绝不阻断）**：
     - 只要 `primaryChange != null`（且 `before`/`after` 任一非空或不同），记录 `WARN` 说明 Paimon 1.3.2 不支持在线修改主键，跳过该子项。
   - **(2) `checkChange` / `constraintChange`（始终警告跳过）**：
     - Paimon 1.3.2 无列级 CHECK/通用约束对象，记录 `WARN` 跳过。
   - **(3) `defaultChange`（始终警告跳过，证据 E-PM-09）**：
     - 记录 `WARN`（注明 Paimon 不回填历史读且影响 Deduplicate 显式 NULL 校验）并跳过。
   - **(4) `dataTypeChange`（类型演进核心路径，证据 E-TAP-05, E-PM-04~06, E-CN-02~04）**：
     - 若 `dataTypeChange != null && StringUtils.isNotBlank(dataTypeChange.getAfter())`：
       - **注意**：完全忽略 `dataTypeChange.getBefore()`，以 `currentField.type()` 为当前类型；用 `PaimonDataTypeConverter.toPaimonDataType(new TapField(fieldName, dataTypeChange.getAfter()))` 解析目标类型 `targetType`。
       - 先做 `PaimonTypeEvolutionCompatibility.analyze(currentField.type(), targetType, disableExplicit)`：
         - `IDENTICAL` → 无操作跳过（即使在主键/分区键列上，只要物理类型没变，例如 `VARCHAR(50) -> VARCHAR(50)` 或仅修改注释时附带了同类型，也不应误报！）；
         - `SUPERSET_NOOP` → 记 INFO/WARN 跳过（例如主键/普通列在 Paimon 本身是 `STRING`，上游改 `VARCHAR(50) -> VARCHAR(20)`，实际物理类型未变，不触发 `alterTable`！）；
         - `COMPATIBLE_WIDEN` → 再检查**受保护键角色禁止改类型**：
           - `partitionKeys` → `ALTER_PARTITION_KEY_TYPE_UNSUPPORTED`（证据 E-PM-04 `SchemaManager:419`）；
           - `primaryKeys` → `ALTER_PRIMARY_KEY_TYPE_UNSUPPORTED`（证据 E-PM-04 `SchemaManager:420`）；
           - `bucketKeys` → `ALTER_BUCKET_KEY_TYPE_UNSUPPORTED`（防止改变分桶哈希路由，补齐 Paimon 1.3.2 缺口，证据 E-PM-04）；
           - `_hash_key` 或其源主键列 → `ALTER_HASH_KEY_SOURCE_TYPE_UNSUPPORTED`（防止改变 `PaimonSyntheticHashKey` 线格式标签，证据 E-CN-03）；
           - `rowkind.field` 且 `targetType` 不属于 `CHARACTER_STRING` → `ALTER_ROWKIND_FIELD_TYPE_UNSUPPORTED`（证据 E-CN-04）；
           - `record-level.time-field` 且 `targetType` 非 `INT`/`BIGINT`/`TIMESTAMP`/`TIMESTAMP_LTZ` → `ALTER_RECORD_LEVEL_TIME_FIELD_TYPE_UNSUPPORTED`（证据 E-PM-10）；
           - 以上均通过 → 追加 `SchemaChange.updateColumnType(fieldName, targetType.copy(currentField.type().isNullable()), true)`（`keepNullability = true`，证据 E-PM-01）。
         - `INCOMPATIBLE` → 记录 `INCOMPATIBLE_TYPE_CHANGE` 违例（`FAIL` 阻断；`SKIP` 警告跳过）。
   - **(5) `nullableChange`（可空性变更，证据 E-PM-05, E-PM-07）**：
     - 若 `nullableChange != null && nullableChange.getAfter() != null`：
       - `boolean currentNullable = currentField.type().isNullable();`
       - `boolean targetNullable = nullableChange.getAfter();`
       - 若 `currentNullable == targetNullable` → 无操作跳过；
       - 若 `currentNullable && !targetNullable`（`NULL -> NOT NULL` 收紧非空）→ **始终警告跳过**（元数据限制，不阻断）；
       - 若 `!currentNullable && targetNullable`（`NOT NULL -> NULL` 放宽可空）：
         - 若 `fieldName` 为 Paimon 物理主键（或 `_hash_key` / 源主键列）→ **始终警告跳过**（主键不可为可空，证据 E-PM-07 `SchemaManager:462-465`）；
         - 否则 → 追加 `SchemaChange.updateColumnNullability(fieldName, true)`。
   - **(6) `commentChange`（列注释变更，证据 E-PM-08）**：
     - 若 `commentChange != null` 且 `!Objects.equals(currentField.description(), commentChange.getAfter())`：
       - 追加 `SchemaChange.updateColumnComment(fieldName, commentChange.getAfter())`。
5. **原子性**：
   - 若策略为 `FAIL` 且产生任意 `DdlViolation`：整条 `TapAlterFieldAttributesEvent` 不执行任何 `SchemaChange`（防止半提交），抛出 `PaimonSchemaEvolutionException`；
   - 若策略为 `SKIP`：跳过不兼容子项并记警告，其余已规划的安全子项（如 `UpdateColumnComment`）在单次 `catalog.alterTable` 中原子提交。

---

### 5.4 运行时同步屏障、Drain 与 Writer 重建时序

```mermaid
sequenceDiagram
    participant E as TapData Engine
    participant C as PaimonConnector
    participant X as PaimonSchemaEvolutionExecutor
    participant S as PaimonService (PaimonTableDdlHost)
    participant W as PaimonTableWriteContext (旧 RowType)
    participant P as Paimon 1.3.2 Catalog / SchemaManager

    E->>C: newField / alterFieldName / alterFieldAttributes
    C->>X: execute*(context, event)
    X->>S: executeSchemaEvolution(tableName, plannerFn)
    Note over S: enterIngress("DDL") + throwIfStickyWriteFailure()
    Note over S: synchronized(commitLocks[tableKey])
    S->>P: catalog.getTable(identifier) (读取实时 TableSchema)
    S->>X: plannerFn.plan(liveTableSchema, keyRoles, policy)
    alt 计划含 FAIL 违例
        X-->>S: 返回含 violations 的 Plan
        S-->>X: 不关闭旧 Writer，抛出 PaimonSchemaEvolutionException (并记录 sticky failure)
        X-->>E: 抛错阻断任务
    else 无 SchemaChange (无操作 / 幂等跳过 / 仅警告 / SKIP)
        X-->>S: 输出 WARN/INFO 日志
        Note over S: 保持活跃 Writer 不拆毁，直接返回
        S-->>E: 正常返回
    else 需要执行 catalog.alterTable
        Note over S: drainingTables.add(tableKey)
        S->>W: flushTableLocked(tableKey, "DDL", false) 提交全部旧 Schema 缓冲 DML
        S->>W: tableWriteContexts.remove + detachedContext.close()
        S->>P: catalog.alterTable(identifier, plan.changes(), false)
        Note over P: SchemaManager.commitChanges CAS 写入 schema-(id+1)；CachingCatalog 自动失效表缓存
        Note over S: finally: invalidateTableDerivedCaches + clearWriterDerivedStateAfterDdl + remove drainingTables
        S->>E: 锁外 executeCallbacks(ready, false) + asyncCommitScheduler.stateChanged()
        S-->>E: 正常返回
    end
    E->>C: 后续 DML (新 Schema)
    C->>S: writeRecord -> catalog.getTable 获取 schema-(id+1) -> 新建 PaimonTableWriteContext
```

#### 关键生命周期不变量

1. **禁止未提交旧行与新 Schema 混写**：只要 `plan.requiresCatalogAlter()` 为真，必须在 `commitLocks[tableKey]` 锁内先完成 `flushTableLocked(tableKey, "DDL", false)` 并关闭旧 `PaimonTableWriteContext`，之后才调用 `catalog.alterTable`（保证 `DataFileMeta.schemaId` 与每行物理 `RowType` 100% 对齐，避免 `REVIEW-paimon-1.3.2-tapdata-2026-11-18.md` 中指出的旧 writer / 错位 `RowType` 风险）。
2. **保护既有 `unsafeResourceOwners` 与停止屏障**：关闭旧 `PaimonTableWriteContext` 沿用 `runTableDdl:1017-1025` 相同的 `cleanupComplete()` 检查；若旧 context 清理未完成，标记 `unsafeResourceOwners` 并中止 DDL，绝不越过未释放的 spill/compaction 屏障继续修改表。
3. **无操作路径零扰动**：当 DDL 为无操作、重放幂等跳过、仅主键变更警告或 `SKIP` 跳过时，不标记 `drainingTables`、不强制 flush、不关闭活跃 writer（尤其保护 `KEY_DYNAMIC` 的 RocksDB 本地索引不被无谓重建）。
4. **失败粘性围栏一致性**：
   - 若在 `FAIL` 策略下抛出 `PaimonSchemaEvolutionException`（或 `catalog.alterTable` / drain 抛出异常），调用 `recordStickyFailure(failure)` 封锁该 `PaimonService` 实例，阻止后续在引擎重试/清理期间出现错误 schema 写入（与 `PaimonService.java:1029-1031` 一致）。
   - 若 `SKIP` 或警告跳过成功返回，**禁止**调用 `recordStickyFailure`。
5. **5 种分桶模式全覆盖**：
   - `HASH_FIXED`（主键固定桶 + 无主键固定桶）、`HASH_DYNAMIC`、`KEY_DYNAMIC`、`POSTPONE_MODE`、`BUCKET_UNAWARE` 均经统一 `PaimonTableDdlHost` drain + 重建 writer 路径。
   - **特别注意 `POSTPONE_MODE` 与 `KEY_DYNAMIC`**：`flushTableLocked` 提交后关闭旧 writer（`KEY_DYNAMIC` 关闭并释放 RocksDB 租约），下次 DML 按新 `TableSchema` 重建 `GlobalIndexAssigner` / `PostponeBucketWriterStrategy`，不留旧 `RowType` 残留。

---

## 6. Code Style（代码风格规范）

遵循现有 `connectors/paimon-plus-connector` 风格（Java 8 语法、显式 `Objects.requireNonNull`、不可变值对象、结构化错误码与源码证据注释、**日志绝不输出行值/敏感凭据**）：

```java
// 示例：ddl 包内异常模型的典型风格（Java 8 兼容，无行数据泄露）
public final class PaimonSchemaEvolutionException extends IllegalStateException {

    private static final long serialVersionUID = 1L;
    private final String reasonCode;
    private final String tableKey;
    private final String fieldName;

    public PaimonSchemaEvolutionException(
            String reasonCode, String tableKey, String fieldName, String reason) {
        this(reasonCode, tableKey, fieldName, reason, null);
    }
}
```

- **Java 8 语法硬约束**：禁止使用 `var`、`List.of`/`Map.of`、`switch` 表达式、`record`、文本块（`pom.xml:16-19` 生产源码编译目标为 Java 8）。
- **源码证据注释规范**：关键 Paimon 1.3.2 限制与安全门禁上方用 Javadoc/注释标明上游类、方法、行号与固定 commit（`apache/paimon@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`），与 `PaimonWriteSemanticContractResolver.java` / `PaimonService.java` 风格一致。
- **日志安全规范**：DDL 日志仅记录 `tableKey`、`fieldName`、`oldType`/`newType`、`reasonCode`、`policy`，严禁打印源行内容或存储密钥。

---

## 7. Testing Strategy（测试策略与验收矩阵）

- **测试框架**：JUnit 5 (`org.junit.jupiter`) + Mockito（用于单元测试与 `PaimonTableDdlHost` 交互测试）+ 真实本地文件系统 Paimon 1.3.2 表（`@TempDir`，用于端到端写入 → DDL → 写入 → 物理回读验证）。
- **测试分层与位置**（全部位于 `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/`）：

| 层级 | 测试类 | 覆盖重点 |
| --- | --- | --- |
| 单元测试（配置） | `config/PaimonIncompatibleDdlPolicyTest.java`、`config/PaimonConfigSchemaEvolutionTest.java` | `spec.json` 字段与 3 语言词条完整性、`FAIL`/`SKIP` 默认值、大小写解析、表级覆盖、`validate()` 拒绝非法值。 |
| 单元测试（类型矩阵） | `ddl/PaimonTypeEvolutionCompatibilityTest.java` | 全量类型矩阵：所有 `IDENTICAL`、`SUPERSET_NOOP`（含 `STRING -> VARCHAR(20)`、`VARCHAR(50) -> VARCHAR(20)`、`BYTES -> VARBINARY(20)`）、`COMPATIBLE_WIDEN`（含 `DECIMAL` 整数/小数位边界、`INT -> DECIMAL`、`TIMESTAMP` 扩宽、`primitive -> STRING`）、`INCOMPATIBLE`（`BIGINT -> INT`、`STRING -> INT`、`DECIMAL` 缩窄、`TIME(0) -> TIME(3)` 受 `CastExecutors` 拦截、`CHAR` 补齐、`disable-explicit-type-casting=true` 拦截）、以及 `isExistingCompatibleWithReplay`（多步 DDL 重放）。 |
| 单元测试（键角色） | `ddl/PaimonTableKeyRolesTest.java` | 物理主键、分区键、显式/隐式分桶键、`_hash_key` 与源主键依赖、`rowkind.field`、`record-level.time-field`、`SpecialFields` 系统保留名与 `_KEY_*` 前缀识别。 |
| 单元测试（规划器） | `ddl/PaimonSchemaEvolutionPlannerTest.java` | 3 类事件全部规则：多列 `TapNewFieldEvent`、`NOT NULL` 放宽、默认值/主键忽略告警；`TapAlterFieldNameEvent` 四分支（正常/重放/目标冲突/源缺失）与 6 类键角色保护；`TapAlterFieldAttributesEvent` 复合属性（同事件含类型+注释+收紧非空+主键+默认值）、忽略 `dataTypeChange.before`、原子性（`FAIL` 整事件拒绝 vs `SKIP` 仅跳过不兼容项）。 |
| 单元测试（执行器） | `ddl/PaimonSchemaEvolutionExecutorTest.java` | `PaimonTableDdlHost` 编排：无操作/仅主键警告/`SKIP` 不触发 drain 与关闭 writer；`FAIL` 抛 `PaimonSchemaEvolutionException` 且记录 sticky failure；正常 `alterTable` 按序 drain → close → alter → invalidate → callback。 |
| 真实 Paimon 1.3.2 集成测试 | `ddl/PaimonSchemaEvolutionIntegrationTest.java` | **真实本地 Paimon 1.3.2 表**端到端验证：① 写旧行（保留未提交缓冲）→ `ADD`（含 `NOT NULL` 放宽、多列、注释）→ 写新行 → 回读校验历史行新列为 `NULL`、新行值正确；② 写旧行 → `RENAME` → 写新行 → 回读校验历史行沿 `fieldId` 映射至新列名；③ 写旧行 → `ALTER`（`INT -> BIGINT`、`VARCHAR(20) -> VARCHAR(100)`、`DECIMAL(10,2) -> DECIMAL(18,4)`、`NOT NULL -> NULL`、`comment`）→ 写新行 → 回读逐列保真；④ 崩溃重放幂等（重复 `ADD`、先 `ADD INT` 再 `ALTER BIGINT` 后重放两者、重复 `RENAME a -> b`）；⑤ `FAIL` vs `SKIP` 节点策略切换及表级覆盖；⑥ **5 种桶模式**（`HASH_FIXED` PK & append、`HASH_DYNAMIC`、`KEY_DYNAMIC`、`POSTPONE_MODE`、`BUCKET_UNAWARE`）+ **`_hash_key` 合成主键表**（允许普通列演进、阻断源主键列重命名/改类型）；⑦ `PaimonConnector.registerCapabilities` 能力集合断言（含 3 个能力、不含 `dropFieldFunction`）。 |

- **变异检验要求**：每项核心生产任务须执行至少 1 次定向变异检验（例如反转 `keepNullability`、去掉 `bucketKeys` 保护、去掉 `dataType.copy(true)` 放宽、去掉 `SUPERSET_NOOP` 判定、取消重放幂等判断），确认对应测试失败后立即还原。

---

## 8. Boundaries & Risks（边界、约束与已知风险）

### 8.1 三级工程边界

- **Always（必须做）**：
  - 全部代码改动保持在 `connectors/paimon-plus-connector` 内，保持 Java 8 生产编译兼容；
  - 每次修改后运行定向单测与模块常规全量回归，确保零回归、零 `git diff --check` 警告；
  - 任何对 Paimon 1.3.2 行为的判断均须可回溯到 `release-1.3.2@c05f7d1f` 源码或真实本地表测试；
  - 保持 `PaimonService` 与 `PaimonConnector` 的改动为薄接缝，业务逻辑沉淀在 `ddl/` 包内。
- **Ask First（改动前须先征询）**：
  - 若需要改动 `tapdata` 引擎或 `tapdata-common-lib`（PDK）；
  - 若需要新增任何 Maven 依赖或修改父 `pom.xml`；
  - 若要启用删列（`TapDropFieldEvent`）、表重命名（`TapRenameTableEvent`）或改变默认策略（当前默认 `FAIL`）。
- **Never（严禁做）**：
  - 禁止跳过或删除失败测试以换取绿灯；
  - 禁止在 DDL 异常或日志中打印用户业务字段值、S3/OSS 密钥；
  - 禁止在 `catalog.alterTable` 前跳过缓冲 DML drain 或继续复用旧 `RowType` 的 `PaimonTableWriteContext`；
  - 禁止覆写仓库中已有的 `tasks/plan.md`、`tasks/todo.md` 或 `tasks/spill-owner-isolation/*`；
  - 禁止改动工作区中他人的未提交/已暂存文件（如根目录 `pom.xml`、`scripts/mysql-cdc-types-*.sql`）。

### 8.2 已知引擎耦合与 `SKIP` 策略风险（带源码证据）

1. **DDL 后异步位点滞后窗口（证据 E-TAP-08）**：因 `HazelcastTargetPdkBaseNode.java:2128` 在 `offsetCallbackEnable=true` 时不直接推进 DDL 事件位点，若 DDL 成功后任务崩溃重启会重放该 DDL。本 Spec 通过 §5.3 受控重放幂等性缓解 `ADD`/`RENAME`/`ALTER` 重放；但若外部在两次重放之间手工新建了与 `RENAME` 目标同名的不相关兼容类型列，存在极低概率被识别为重放已生效（已按确认决策接受，并显式输出 `WARN` 日志可审计）。
2. **`SKIP` 策略后的后续 DML 行为（证据 E-TAP-07, E-CN-02, E-CN-04）**：当用户将 `incompatibleDdlPolicy` 设为 `SKIP` 时，连接器跳过 `catalog.alterTable` 并正常返回，引擎侧 `TapTable` 已更新为新结构，而 Paimon 物理表保持旧结构：
   - 若跳过的是**类型缩窄/变窄**（如 `BIGINT -> INT` 保持 `BIGINT`，或 `STRING -> INT` 保持 `STRING`），后续 DML 值经 `PaimonDataTypeConverter.toInternalValue` 仍可安全写入旧宽类型；
   - 若跳过的是**物理主键/分区键重命名**或**不兼容反向类型**（如 Paimon 为 `INT` 而上游改成了非数字 `STRING` `"abc"`），后续 DML 写入时仍会被 `PaimonDmlImageValidator`（`L216-220, L246-247`）或 `PaimonDataTypeConverter.toInternalValue`（`L170-173`）捕获并报错，不会静默写入错位主键或损坏数据。
3. **跨进程/外部并发 DDL**：`PaimonService.commitLocks` 仅串行化当前 `PaimonService` 实例内对同表的写入与 DDL；多 JVM 并发修改同一物理表的分布式 fencing 沿用连接器既有单写者部署前提（`PaimonService.java:97-101`）。

---

## 9. Success Criteria（验收标准）

以下全部条件满足并有自动化测试证据方可判定 V1 完成：

- **AC-01（能力注册边界）**：`PaimonConnector.registerCapabilities` 注册且仅注册 `newFieldFunction`、`alterFieldNameFunction`、`alterFieldAttributesFunction`（3 个字段 DDL 能力），`getDropFieldFunction()` 保持为 `null`。
- **AC-02（节点配置与校验）**：`spec.json` 目标节点含 `incompatibleDdlPolicy`（默认 `FAIL`，可选 `SKIP`，支持 `x-perTable` 及 3 语言词条）；`PaimonConfig` 正确解析节点默认与表级覆盖并在 `validate()` 拒绝非法值。
- **AC-03（新增列映射与放宽）**：真实 Paimon 1.3.2 表在存在未提交旧行时执行单列/多列 `TapNewFieldEvent`（含 `NOT NULL` 与注释），旧行先提交、新列以可空落盘、后续新行可写，回读历史行新列为 `NULL`、新行值保真；新增列带 `defaultValue` 或 `isPrimaryKey=true` 时记录警告且不阻断。
- **AC-04（列重命名与历史数据映射）**：真实 Paimon 1.3.2 表执行 `TapAlterFieldNameEvent`，旧行先提交、重命名后 `fieldId` 不变、新行按新列名写入、回读历史行与新行均映射至新列名；重命名主键/分区键/分桶键/`_hash_key` 源主键/`rowkind.field`/`record-level.time-field` 按 `FAIL`/`SKIP` 执行。
- **AC-05（列属性复合变更与无损矩阵）**：真实 Paimon 1.3.2 表执行 `TapAlterFieldAttributesEvent`（含类型安全扩宽 + 注释更新 + 放宽可空 + 收紧非空跳过 + 主键变更警告跳过 + 默认值/约束跳过），验证 `keepNullability=true`、忽略 `dataTypeChange.before`、`SUPERSET_NOOP` 不截断历史超长串、`FAIL` 下复合事件全量原子拒绝、`SKIP` 下仅跳过不兼容子项。
- **AC-06（主键变更独立策略）**：无论 `incompatibleDdlPolicy` 为 `FAIL` 还是 `SKIP`，`primaryChange` 始终仅记录警告日志、不抛出异常、不触发无谓 writer 关闭。
- **AC-07（受控重放幂等）**：重复投递 `ADD`（同类型、超集、先 `ADD INT` 后 `ALTER BIGINT` 再重放 `ADD INT`）、重复投递 `RENAME a -> b`（`a` 不存在且 `b` 已存在且兼容）、重复投递已生效的 `ALTER` 均幂等跳过；类型冲突或目标名碰撞按 `FAIL`/`SKIP` 处理。
- **AC-08（5 种桶模式与 `_hash_key`）**：真实本地 Paimon 1.3.2 表覆盖 `HASH_FIXED`（主键表 & 无主键固定桶表）、`HASH_DYNAMIC`、`KEY_DYNAMIC`、`POSTPONE_MODE`、`BUCKET_UNAWARE` 及 `_hash_key` 合成主键表，写 → DDL → 写 → 回读全绿且无旧 writer / spill 租约泄漏。
- **AC-09（架构洁净与全量回归）**：DDL 规划/类型兼容/键角色/执行逻辑完整封装在 `io.tapdata.connector.paimon.ddl` 包内，`PaimonService` 与 `PaimonConnector` 仅为薄接缝；模块全量常规测试（排除 Spark35/RustFS）全绿且 `git diff --check` 干净。

---

## 10. Out of Scope (Deferred to V2)

| 延后项 | 延后原因 |
| --- | --- |
| `TapDropFieldEvent`（删列） | V1 明确不删湖表物理列以保护历史分析数据与下游查询兼容。 |
| 在线主键变更 | Apache Paimon 1.3.2 `SchemaManager` 不支持在线变更主键定义；V1 固定警告跳过。 |
| 表重命名（`TapRenameTableEvent`）及其他表级 DDL | `HazelcastTargetPdkDataNode` 未在目标字段 DDL 链路中分发，且不在本次目标范围。 |
| Paimon 作为源端感知并下发 DDL 事件 | 本次仅做目标端 Schema Evolution 承接。 |
| `TapNewFieldEvent` 列位置重排（`Move` / `AFTER` / `FIRST`） | 上游与目标列序可能存在 `_hash_key`/未同步列差异，指定 `Move` 易触发 `ColumnNotExistException`；追加到表尾最稳健且 Paimon 读时按 `fieldId` 解析。 |
| Paimon 嵌套结构体（`ROW`/`ARRAY`/`MAP`）子字段级 Schema Evolution | 当前连接器按 `PaimonDataTypeConverter:76-82` 将复杂类型统一序列化为 JSON `STRING`，暂无原生嵌套列演进需求。 |
| TapData 引擎侧（`iengine`）同步位点/心跳 DDL 改造 | 改动严格限定在 `connectors/paimon-plus-connector` 内；引擎侧位点滞后窗口已在 §8.2 记录证据并由重放幂等兜底。 |

---

## 11. Open Questions & Implementation Notes

需求访谈与实施前确认已全部收敛：

1. **日志告警前缀**：已采用 `[paimon-ddl]` 统一结构化日志前缀（`event=... table=... field=... policy=... action=WARN/ALTER reasonCode=... detail=...`），严禁打印行值。
2. **表不存在（`TableNotExistException`）行为**：已按 §5.3.1 默认走 `incompatibleDdlPolicy`（`FAIL` 抛 `TABLE_NOT_EXISTS` 并记录 sticky failure，`SKIP` 记警告跳过）。
3. **实施与代码审查补充发现（均已修复并加回归）**：
   - `tapdata-api` `TapTable#primaryKeys(boolean)`（`L226-232`）使用 `TreeMap` 按 `primaryKeyPos` 排序，当 `TapField` 设 `primaryKey=true` 但 `primaryKeyPos=null` 时抛 NPE；`PaimonTableKeyRoles#extractSourcePrimaryKeys` 已增加空安全回退扫描。
   - **Critical（审查捕获）**：TapData 引擎在调用 `alterFieldName` 前已把 `TapTable` 更新为重命名后的列名（`HazelcastTargetPdkBaseNode:1124` / `DDLSchemaHandler:89-100`）；已升级 `PaimonTableKeyRoles#renameRestriction(before, after)` 同时校验 `before`/`after`、合并宿主缓存 `primaryKeyMap` 并在未知源主键时 fail-closed，补充真实引擎顺序重命名回归测试。
   - **Required（审查捕获）**：已补齐 `sequence.field` 转字符类型保护、`file-index.<type>.columns` 重命名保护、`TapNewFieldEvent` 空/空白 `dataType` 拦截、`PaimonConfig#resolveIncompatibleDdlPolicy` 空表名/空白表级覆盖回退与 `nodeConfig` 为空时的 `tableNodeConfig` 绑定，以及三语文档 Limitations 段落同步。
4. **终验基线（2026-11-29）**：模块 `clean package`（`-Dtest='*Test,!PaimonSpark35*Test,!PaimonRustFsIntegrationTest'`）**1,405 项全绿，0 失败、0 错误、0 跳过**（含新增 9 个 DDL/配置测试类 49 项测试）。
