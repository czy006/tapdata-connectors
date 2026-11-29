# Task List: Paimon Plus 目标端 Schema Evolution（V1）

> **Source Spec**：[SPEC-paimon-schema-evolution.md](../../src/doc/specs/SPEC-paimon-schema-evolution.md)\
> **Implementation Plan**：[plan.md](plan.md)\
> **状态**：T01–T10 及 `/code-review-and-quality` 审查修复全部完成并通过模块全量常规回归与打包（1,405 项，0 失败、0 错误、0 跳过）\
> **路径缩写**：
> - `main/` = `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/`
> - `res/` = `connectors/paimon-plus-connector/src/main/resources/`
> - `test/` = `connectors/paimon-plus-connector/src/test/java/io/tapdata/connector/paimon/`
> - `paimon@1.3.2:` = Apache Paimon `release-1.3.2` (`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`)
> - `tapdata:` = 本地引擎 `65add935fdee7fa6bccb5abfb85555b973d69697`
> - `pdk:` = 本地 PDK `b09e683c27808598c01d85ab53cb29d500956d8f`
>
> **命令约定**：
> - `TEST <类>` = `JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home /Users/conradjam/software/apache-maven-3.9.16/bin/mvn -o -B -pl connectors/paimon-plus-connector -am -DskipTests=false -Dtest='<类>' -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false -Djacoco.skip=true -Dmaven.gitcommitid.skip=true test`
> - `PACKAGE` = `JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home /Users/conradjam/software/apache-maven-3.9.16/bin/mvn -o -B -pl connectors/paimon-plus-connector -am -DskipTests=false -Dtest='*Test,!PaimonSpark35*Test,!PaimonRustFsIntegrationTest' -Djacoco.skip=true -Dmaven.gitcommitid.skip=true package`

---

## Phase 1：配置面与基础领域模型（T01–T03 可并行）

### Task 1 (T01): 新增不兼容 DDL 策略枚举与目标节点配置

**Description：** 在 `config/` 新增 `PaimonIncompatibleDdlPolicy`（`FAIL` / `SKIP`），在 `PaimonConfig` 中增加 `incompatibleDdlPolicy` 字段（默认 `"FAIL"`）、支持表级覆盖的解析方法与启动期 `validate()` 校验，并在 `spec.json` 的 `configOptions.node.properties`（`x-perTable: true`，`$inputs.length > 0` 可见）及 `en_US` / `zh_CN` / `zh_TW` 词条中暴露该目标节点开关。

**Reference Code & Evidence（参考代码与证据）：**
- `PaimonConnector.java#onStart` (`L72-86`)：节点配置与表级配置分别经 `paimonConfig.load(nodeConfig)` 和 `paimonConfig.setTableConfig(connectionContext.getTableNodeConfig())` 注入。
- `PaimonConfig.java` (`L536-558, L732-736`)：参考 `enablePrimaryKeyUpdate` / `enableDeduplicateUpdateAfterCompletenessCheck` 的 `getTableConfigValue(...)` 覆盖模式及 `validate()` 启动校验入口。
- `spec.json` (`L207-217, L683-728, L795-799, L861-865, L927-931`)：目标节点配置 `x-tableConfigScope: ["target"]`、`x-perTable: true`、`x-reactions` 与三语词条结构。
- `pdk:ConnectorFunctions.java#getCapabilities` (`L195-224`)：DDL 能力由反射自动发现，故**不**修改 `spec.json#capabilities`。

**Acceptance criteria：**
- [x] `PaimonIncompatibleDdlPolicy.parse(null / "")` 返回 `FAIL`；`"fail"`/`"SKIP"` 大小写不敏感解析；非法值抛 `IllegalArgumentException`（Spec §5.1, AC-02）
- [x] `PaimonConfig.getIncompatibleDdlPolicy(tableName)` 优先读取 `tableConfig` 单表覆盖，缺省回退节点值，默认 `FAIL`；`PaimonConfig.validate()` 同时校验节点级和所有表级覆盖值
- [x] `spec.json` JSON 合法，`incompatibleDdlPolicy` 位于 `configOptions.node.properties`（`x-index: 160`, `x-perTable: true`, `default: "FAIL"`），且 `en_US`/`zh_CN`/`zh_TW` 词条键完整一一对应

**Verification：**
- [x] `TEST PaimonIncompatibleDdlPolicyTest,PaimonConfigTest` 全绿
- [x] 变异检验：将默认值临时改为 `"SKIP"` 或移除 `validate()` 中对 `tableConfig` 的校验，确认对应测试失败并还原

**Dependencies：** None\
**Files likely touched：**
- `main/config/PaimonIncompatibleDdlPolicy.java`（新增）
- `main/config/PaimonConfig.java`（修改）
- `res/spec.json`（修改）
- `test/config/PaimonIncompatibleDdlPolicyTest.java`（新增）

**Estimated scope：** Medium (4 files)

---

### Task 2 (T02): 新增 DDL 异常模型、执行计划与受保护列角色解析

**Description：** 在新包 `io.tapdata.connector.paimon.ddl` 中落地 3 个基础不可变类型：`PaimonSchemaEvolutionException`（继承 `IllegalStateException`，因既有 `PaimonFatalWriteException` 为 `final`，带结构化 `reasonCode`/`tableKey`/`fieldName`，绝不记录行值）、`PaimonSchemaEvolutionPlan`（承载 `changes`、`warnings`、`violations` 与 `requiresCatalogAlter()`），以及 `PaimonTableKeyRoles`（从 Paimon 实时 `TableSchema` 与源 `TapTable`/配置提取受保护列集合与系统保留名判定）。

**Reference Code & Evidence（参考代码与证据）：**
- `paimon@1.3.2:paimon-api/src/main/java/org/apache/paimon/schema/TableSchema.java` (`L165-236`)：`primaryKeys()`、`partitionKeys()`、`bucketKeys()`（含显式 `bucket-key` 与无主键/有主键推导逻辑）。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java` (`L375, L419-420, L699-800`)：Paimon 原生限制分区键重命名、分区键/主键改类型；`applyRenameColumnsToOptions` 未覆盖 `rowkind.field` 与 `record-level.time-field`。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaValidation.java` (`L165-178, L195-217, L227-233`)：`SYSTEM_FIELD_NAMES`、`_KEY_` 前缀校验、`record-level.time-field` 类型白名单与 `rowkind.field` 存在性校验。
- `paimon@1.3.2:paimon-api/src/main/java/org/apache/paimon/table/SpecialFields.java` (`L63-97`)：`SpecialFields.isSystemField(String)` 定义（`_SEQUENCE_NUMBER`, `_VALUE_KIND`, `_LEVEL`, `rowkind`, `_ROW_ID`, `_KEY_*`）。
- `PaimonService.java` (`L93, L104-106, L1663-1699`) & `PaimonSyntheticHashKey.java` (`L23-43, L53-108`)：`_hash_key` 与 `tapdata.hash-key.encoding-version` 识别；源主键按字典序参与 MD5 编码且携带值类型 tag。
- `PaimonWriteSemanticContractResolver.java` (`L100-140`)：`rowkind.field` 必须为字符类型且与主键/分区键/`sequence.field` 互斥。

**Acceptance criteria：**
- [x] `PaimonTableKeyRoles.from(tableSchema, tapTable, hashKeyEnabled)` 准确识别物理主键、分区键、显式与默认分桶键、`_hash_key` 与其源主键依赖、`rowkind.field`、`sequence.field`、`record-level.time-field`
- [x] `PaimonTableKeyRoles.isReservedColumnName(name)` 拦截全部 `SpecialFields.isSystemField(name)`（含 `_KEY_*`）及 `"_hash_key"`
- [x] `PaimonSchemaEvolutionPlan` 不可变；`requiresCatalogAlter()` 仅在 `changes` 非空且无 `FAIL` 违例语义下成立；`PaimonSchemaEvolutionException` 消息仅包含元数据键名与错误码

**Verification：**
- [x] `TEST PaimonTableKeyRolesTest` 全绿
- [x] 变异检验：从 `PaimonTableKeyRoles` 移除 `bucketKeys` 或 `_hash_key` 源主键保护，确认对应断言失败并还原

**Dependencies：** None（可与 T01、T03 并行）\
**Files likely touched：**
- `main/ddl/PaimonSchemaEvolutionException.java`（新增）
- `main/ddl/PaimonSchemaEvolutionPlan.java`（新增）
- `main/ddl/PaimonTableKeyRoles.java`（新增）
- `test/ddl/PaimonTableKeyRolesTest.java`（新增）

**Estimated scope：** Medium (4 files)

---

### Task 3 (T03): 实现 Paimon 1.3.2 无损类型演进兼容性矩阵

**Description：** 实现纯函数分析器 `PaimonTypeEvolutionCompatibility`，基于当前 Paimon 实时列 `DataType`、经 `PaimonDataTypeConverter` 解析的目标 `DataType` 以及目标表的 `disable-explicit-type-casting` 选项，精确判定 `IDENTICAL` / `SUPERSET_NOOP` / `COMPATIBLE_WIDEN` / `INCOMPATIBLE`，并提供重放兼容判定方法 `isExistingCompatibleWithReplay`。

**Reference Code & Evidence（参考代码与证据）：**
- `paimon@1.3.2:paimon-api/src/main/java/org/apache/paimon/CoreOptions.java` (`L1897-1903`)：`DISABLE_EXPLICIT_TYPE_CASTING` 默认 `false`，导致 Paimon 默认允许有损显式强转。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java` (`L286-292, L438-447`)：`UpdateColumnType` 强依赖 `DataTypeCasts.supportsCast(source, target, !disableExplicitTypeCasting) && CastExecutors.resolve(source, target) != null`。
- `paimon@1.3.2:paimon-api/src/main/java/org/apache/paimon/types/DataTypeCasts.java` (`L75-178, L221-243`)：隐式规则仅检查 `DataTypeRoot`（未校验精度/长度，放行 `TIMESTAMP->DATE`、`DECIMAL->FLOAT` 等有损转换）；`VARCHAR` 对非字符原语为 `explicitFromFamily`。
- `paimon@1.3.2:paimon-common/src/main/java/org/apache/paimon/casting/CastExecutors.java` (`L44-87`)：已注册的全部 `CastRule` 清单（确认无 `TimeToTimeCastRule`）。
- `paimon@1.3.2:paimon-common/src/main/java/org/apache/paimon/casting/NumericPrimitiveCastRule.java` (`L44-57`)、`StringToNumericPrimitiveCastRule.java` (`L44-60`)、`DecimalToDecimalCastRule.java` (`L41-46`)、`TimestampToTimestampCastRule.java` (`L51-77`)、`StringToStringCastRule.java` (`L40-43`)、`BinaryToBinaryCastRule.java` (`L39-41`)：读时强转具体行为。
- `paimon@1.3.2:paimon-common/src/main/java/org/apache/paimon/data/Decimal.java` (`L182-193`) & `DecimalUtils.java` (`L97-99`)：`HALF_UP` 舍入且整数位超限时返回 `null`。
- `paimon@1.3.2:paimon-common/src/main/java/org/apache/paimon/utils/BinaryStringUtils.java` (`L360-385`)：`VARCHAR`/`VARBINARY` 变短会静默截断、`CHAR`/`BINARY` 变长会补空格/补零。

**Acceptance criteria：**
- [x] `IDENTICAL`：忽略 nullability 相等的类型一律返回 `IDENTICAL`
- [x] `SUPERSET_NOOP`：`STRING`/`VARCHAR(n1)` → `VARCHAR(n2)`（`n2 < n1`）与 `BYTES`/`VARBINARY(n1)` → `VARBINARY(n2)`（`n2 < n1`）返回 `SUPERSET_NOOP`；`CHAR`/`BINARY` 定长类型不进入 `SUPERSET_NOOP`
- [x] `COMPATIBLE_WIDEN`：完整覆盖 Spec §5.2 白名单（整数扩宽、`FLOAT->DOUBLE`、`TINYINT/SMALLINT/INT->DOUBLE`、`INT*->DECIMAL` 整数位校验、`DECIMAL` 整数与小数位双单调不减、`CHAR/VARCHAR->VARCHAR/STRING`、`BINARY/VARBINARY->VARBINARY/BYTES`、`TIMESTAMP/TIMESTAMP_LTZ` 精度提升、非禁用显式强转时标量原语 → `STRING`），并二次调用 `DataTypeCasts.supportsCast` 与 `CastExecutors.resolve != null`
- [x] `INCOMPATIBLE`：拦截 `BIGINT->INT`、`BIGINT->DOUBLE`、`DOUBLE->FLOAT`、`STRING->INT`、`DECIMAL(18,4)->DECIMAL(10,2)`、`TIMESTAMP(6)->TIMESTAMP(3)`、`TIMESTAMP->DATE`、`TIME(0)->TIME(3)`、`CHAR(5)->CHAR(10)`、`VARCHAR->CHAR`、`disableExplicit=true` 时的 `INT->STRING`
- [x] `isExistingCompatibleWithReplay(existing, replayed, disableExplicit)` 对 `existing=BIGINT, replayed=INT` 返回 `true`，对 `existing=INT, replayed=STRING` 返回 `false`

**Verification：**
- [x] `TEST PaimonTypeEvolutionCompatibilityTest` 全绿（覆盖全部矩阵条目及边界值）
- [x] 变异检验：(a) 去掉 `DECIMAL` 整数位 `(p2-s2) >= (p1-s1)` 检查，确认 `DECIMAL(10,2) -> DECIMAL(10,4)` 用例失败；(b) 去掉 `CastExecutors.resolve != null` 门禁，确认 `TIME(0) -> TIME(3)` 用例失败；随后还原

**Dependencies：** None（可与 T01、T02 并行）\
**Files likely touched：**
- `main/ddl/PaimonTypeEvolutionCompatibility.java`（新增）
- `test/ddl/PaimonTypeEvolutionCompatibilityTest.java`（新增）

**Estimated scope：** Small (2 files)

---

### Checkpoint A（T01–T03 之后）
- [x] `TEST PaimonIncompatibleDdlPolicyTest,PaimonTableKeyRolesTest,PaimonTypeEvolutionCompatibilityTest` 全绿
- [x] 现有连接器生产路径零变更，确认无编译警告与 Java 8 语法违规

---

## Phase 2：规划器与执行器（T04 → T05 → T06 串行）

### Task 4 (T04): 实现 `TapNewFieldEvent` 与 `TapAlterFieldNameEvent` 纯函数规划器

**Description：** 新增 `PaimonSchemaEvolutionPlanner`，实现 `planNewFields(...)` 与 `planRenameField(...)`：覆盖多列原子新增、强制放宽 `NOT NULL` 为可空、保留列名拦截、新增列带 `defaultValue`/`isPrimaryKey` 告警跳过、重放幂等检查（含同事件内重复列和多步 DDL 重放），以及 `RENAME` 四分支（标准重命名、受控重放跳过、目标冲突、源缺失）与 6 类键角色保护。

**Reference Code & Evidence（参考代码与证据）：**
- `pdk:TapNewFieldEvent.java` (`L9-39`) & `TapField.java` (`L33-233`)：`List<TapField> newFields`、`nullable`、`comment`、`defaultValue`、`isPrimaryKey`/`primaryKeyPos`。
- `pdk:TapAlterFieldNameEvent.java` (`L6-40`) & `ValueChange.java` (`L5-52`)：`nameChange.before` / `nameChange.after`。
- `tapdata:HazelcastTargetPdkDataNode.java#executeNewFieldFunction` (`L847-858`)：引擎已将 `newField.dataType` 映射为 Paimon 目标类型字符串。
- `tapdata:HazelcastTargetPdkBaseNode.java#flushSyncProgressMap` (`L2067-2134`)：开启 `flush_offset_callback` 时 DDL 后不立即落盘位点，重启会重放已生效的 `ADD`/`RENAME`。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java` (`L316-401`)：`AddColumn` 强校验 `isNullable()`（`L319-323`）且不设 `defaultValue`（`L334-335`）；`RenameColumn` 校验 `assertNotUpdatingPartitionKeys`（`L375`）、列存在与目标不冲突（`L382-383`）。
- `paimon@1.3.2:paimon-api/src/main/java/org/apache/paimon/schema/SchemaChange.java` (`L96-119`)：`SchemaChange.addColumn(name, type, comment)`、`SchemaChange.renameColumn(oldName, newName)`。
- `PaimonDataTypeConverter.java#toPaimonDataType` (`L30-91`)：唯一类型解析入口。

**Acceptance criteria：**
- [x] `planNewFields`：单次多列事件全部转为 nullable `AddColumn`（保留 `comment`，`move=null`）；`NOT NULL`/`defaultValue`/`isPrimaryKey=true` 记录结构化告警；已存在且兼容列幂等跳过；存在类型冲突或保留名冲突时 `FAIL` 整批拒绝（`changes` 为空、含违例），`SKIP` 仅跳过冲突列保留安全列（AC-03, AC-07）
- [x] `planRenameField`：`before.equals(after)` 静默无操作；6 类受保护列重命名与系统保留目标名按 `FAIL`/`SKIP` 处理；`old` 缺失且 `new` 存在时结合 `TapTable` 类型做受控重放跳过（类型冲突走策略）；双存在/双缺失走策略（AC-04, AC-07）

**Verification：**
- [x] `TEST PaimonSchemaEvolutionPlannerTest` 全绿
- [x] 变异检验：(a) 去掉 `targetType.copy(true)` 放宽逻辑，确认 `NOT NULL` 新增列测试失败；(b) 去掉 `RENAME` 重放分支，确认重放用例失败；随后还原

**Dependencies：** T01、T02、T03\
**Files likely touched：**
- `main/ddl/PaimonSchemaEvolutionPlanner.java`（新增）
- `test/ddl/PaimonSchemaEvolutionPlannerTest.java`（新增）

**Estimated scope：** Small (2 files)

---

### Task 5 (T05): 实现 `TapAlterFieldAttributesEvent` 复合属性规划与原子性策略

**Description：** 在 `PaimonSchemaEvolutionPlanner` 中实现 `planAlterFieldAttributes(...)`，按确定性顺序独立评估 7 个 `ValueChange` 属性，严格以 Paimon 实时 `TableSchema` 为当前状态源，保证复合事件在 `FAIL` 下全量原子拒绝、在 `SKIP` 下仅跳过不兼容子项并保留安全子项，`primaryChange`、`NULL -> NOT NULL`、PK 放宽可空、`defaultChange`、`checkChange`、`constraintChange` 始终警告跳过。

**Reference Code & Evidence（参考代码与证据）：**
- `pdk:TapAlterFieldAttributesEvent.java` (`L12-225`)：7 个变更字段（`dataTypeChange`, `nullableChange`, `commentChange`, `defaultChange`, `primaryChange`, `checkChange`, `constraintChange`）。
- `tapdata:HazelcastTargetPdkDataNode.java#executeAlterFieldAttrFunction` (`L939-953`)：引擎仅覆写 `dataTypeChange.after`，`before` 不可信。
- `paimon@1.3.2:paimon-api/src/main/java/org/apache/paimon/schema/SchemaChange.java` (`L133-157`)：`updateColumnType(fieldName, newDataType, true)`（`keepNullability=true`）、`updateColumnNullability`、`updateColumnComment`。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java` (`L417-503, L602-615`)：`UpdateColumnType` 禁改分区键与主键、`keepNullability=true` 保持可空性；`UpdateColumnNullability` 禁放宽主键（`L462-465`）且默认禁 `NULL->NOT NULL`（`L607-614`）；`UpdateColumnComment` 无键限制。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaEvolutionUtil.java` (`L222-223`)、`TableWriteImpl.java` (`L90, L186, L206-208`)、`DefaultValueUtils.java` (`L32-60`)、`PaimonDmlImageValidator.java` (`L252-255`)：`defaultChange` 必须警告跳过。

**Acceptance criteria：**
- [x] `dataTypeChange` 完全忽略 `before`，仅比对 `currentField.type()` 与 `after`；`IDENTICAL`/`SUPERSET_NOOP` 跳过（即便在主键/分区键上也不误报）；`COMPATIBLE_WIDEN` 经键角色校验后发射 `updateColumnType(..., keepNullability=true)`；`INCOMPATIBLE` 或键角色受限走 `FAIL`/`SKIP`（AC-05）
- [x] `primaryChange` 无论 `FAIL`/`SKIP` 均仅产生警告、绝不产生违例；仅含 `primaryChange` 的事件无需进入 `alterTable`（AC-06）
- [x] `nullableChange` 仅在非主键列 `false -> true` 时发射 `updateColumnNullability(col, true)`；`true -> false` 与主键放宽始终警告跳过
- [x] `commentChange` 在注释实际变化时发射 `updateColumnComment`；`defaultChange`/`checkChange`/`constraintChange` 始终警告跳过
- [x] 复合事件原子性：同事件包含“不兼容类型变更 + 合法注释变更”时，`FAIL` 下 `changes` 必须为空且含违例；`SKIP` 下 `changes` 仅含 `updateColumnComment` 且含类型跳过警告（AC-05）

**Verification：**
- [x] `TEST PaimonSchemaEvolutionAttributesPlannerTest` 全绿
- [x] 变异检验：(a) 将 `updateColumnType` 的 `keepNullability` 改为 `false`，确认测试失败；(b) 让 `FAIL` 模式仍输出 `commentChange`，确认原子性测试失败；随后还原

**Dependencies：** T04\
**Files likely touched：**
- `main/ddl/PaimonSchemaEvolutionPlanner.java`（修改）
- `test/ddl/PaimonSchemaEvolutionAttributesPlannerTest.java`（新增）

**Estimated scope：** Small (2 files)

---

### Task 6 (T06): 实现宿主接口 `PaimonTableDdlHost` 与执行编排器 `PaimonSchemaEvolutionExecutor`

**Description：** 定义窄宿主接口 `PaimonTableDdlHost`（将 `PaimonService` 的表级锁、实时表读取、drain、关闭旧 writer、执行 `catalog.alterTable`、缓存失效与 sticky-failure 机制抽象为 1 个受控回调方法），并实现 `PaimonSchemaEvolutionExecutor` 承接 3 个入口方法（含快速空事件/纯主键变更短路、日志输出、`TableNotExistException` 分策略处理、`FAIL` 抛 `PaimonSchemaEvolutionException`）。

**Reference Code & Evidence（参考代码与证据）：**
- `PaimonService.java#runTableDdl` (`L987-1053`)：既有表级锁、ingress 准入、sticky failure 围栏、`flushTableLocked(..., "DDL", false)`、关闭旧 `PaimonTableWriteContext`、`cleanupComplete()` 检查、`invalidateTableDerivedCaches`、`microBatchCoordinator.clearWriterDerivedStateAfterDdl`、`executeCallbacks`。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/catalog/CachingCatalog.java#alterTable` (`L207-213`) & `AbstractCatalog.java#alterTable` (`L448-463`)：`alterTable` 成功后自动失效 Catalog 缓存；表不存在抛 `Catalog.TableNotExistException`。
- `PaimonService.java#recordStickyFailure` (`L1029-1031, L1611-1617`)：阻断性失败须封锁 Service，避免后续陈旧写入混入。

**Acceptance criteria：**
- [x] 纯空事件与仅含 `primaryChange` 的 `TapAlterFieldAttributesEvent` 在进入表级 drain 前即完成警告日志并短路返回（AC-06）
- [x] 当规划结果无 `SchemaChange`（无操作 / 幂等跳过 / `SKIP` 跳过）时，宿主不触发 `flushTableLocked`、不关闭活跃 writer、不记录 sticky failure
- [x] 当规划结果含 `FAIL` 违例或 `TableNotExistException`（在 `FAIL` 下）时，在修改 Paimon 元数据之前抛出 `PaimonSchemaEvolutionException` 并通过宿主记录 sticky failure
- [x] 当规划结果含 `SchemaChange` 时，宿主严格按序执行：表锁内 drain → 关闭旧 writer → `catalog.alterTable(id, changes, false)` → 清理派生缓存 → 锁外执行回调
- [x] 告警日志统一结构化格式（含 tableKey、fieldName、reasonCode、policy），绝不输出字段值

**Verification：**
- [x] `TEST PaimonSchemaEvolutionExecutorTest` 全绿（基于 mock `PaimonTableDdlHost` 验证所有状态转移与调用顺序）
- [x] 变异检验：让 `SKIP` 路径误触发 drain/close，确认 `verify(host, never())` 用例失败并还原

**Dependencies：** T05\
**Files likely touched：**
- `main/ddl/PaimonTableDdlHost.java`（新增）
- `main/ddl/PaimonSchemaEvolutionExecutor.java`（新增）
- `test/ddl/PaimonSchemaEvolutionExecutorTest.java`（新增）

**Estimated scope：** Medium (3 files)

---

### Checkpoint B（T04–T06 之后）
- [x] `TEST PaimonIncompatibleDdlPolicyTest,PaimonTableKeyRolesTest,PaimonTypeEvolutionCompatibilityTest,PaimonSchemaEvolutionPlannerTest,PaimonSchemaEvolutionAttributesPlannerTest,PaimonSchemaEvolutionExecutorTest` 全绿
- [x] 确认 `ddl/` 包各文件职责单一、无循环依赖、生产代码零改动 `PaimonService`/`PaimonConnector`

---

## Phase 3：连接器接线与真实 Paimon 1.3.2 端到端集成（T07 → T08/T09）

### Task 7 (T07): `PaimonService` 实现 `PaimonTableDdlHost` 与 `PaimonConnector` 注册 3 个 PDK 能力

**Description：** 在 `PaimonService` 中实现 `PaimonTableDdlHost`（抽取与 `runTableDdl` 共享的表级锁/drain/close/cleanup 内部辅助方法，新增薄方法 `executeSchemaEvolution(...)` 并暴露 `schemaEvolutionExecutor()`，保持 `PaimonService` 增量 ≤ ~60 行）；在 `PaimonConnector.registerCapabilities` 中注册 `supportNewFieldFunction`、`supportAlterFieldNameFunction`、`supportAlterFieldAttributesFunction`（明确**不**注册 `supportDropFieldFunction`），薄委托给 `PaimonSchemaEvolutionExecutor`。

**Reference Code & Evidence（参考代码与证据）：**
- `PaimonConnector.java#registerCapabilities` (`L190-210`) & `dropTable`/`clearTable` (`L409-433`)：现有能力注册与目标 DDL 方法委托风格。
- `pdk:ConnectorFunctions.java` (`L155-178, L195-224, L527-549`)：`supportNewFieldFunction`、`supportAlterFieldNameFunction`、`supportAlterFieldAttributesFunction`；不调用 `supportDropFieldFunction` 时 `getDropFieldFunction() == null`。
- `tapdata:HazelcastTargetPdkDataNode.java` (`L838-1013`)：引擎调用 `newField` / `alterFieldName` / `alterFieldAttributes` 的参数与异常传播；未注册 `dropFieldFunction` 时记录警告返回 `false`。
- `PaimonService.java#runTableDdl` (`L987-1053`) & `invalidateTableDerivedCaches` (`L1068-1071`)：表级锁、`drainingTables`、`unsafeResourceOwners`、`cleanupComplete()`、`computeHashKey`/`primaryKeyMap` 失效与 `microBatchCoordinator.clearWriterDerivedStateAfterDdl`。

**Acceptance criteria：**
- [x] `PaimonConnector.registerCapabilities` 后：`getNewFieldFunction()`、`getAlterFieldNameFunction()`、`getAlterFieldAttributesFunction()` 均非空，且 `getDropFieldFunction()` 保持为 `null`（AC-01）
- [x] `PaimonService` 新增代码仅为 `PaimonTableDdlHost` 生命周期桥接，不含任何类型矩阵、键角色或属性映射逻辑（AC-09）
- [x] `dropTable` 与 `clearTable` 既有测试（包括 `PaimonServiceSyncStopIntegrationTest`、spill 生命周期测试）100% 保持原语义与通过
- [x] 若旧 `PaimonTableWriteContext.cleanupComplete()` 为 `false`，`executeSchemaEvolution` 标记 `unsafeResourceOwners` 并中止，不执行 `catalog.alterTable`

**Verification：**
- [x] `TEST PaimonConnectorSchemaEvolutionCapabilitiesTest,PaimonServiceSyncStopIntegrationTest` 全绿
- [x] 变异检验：在 `PaimonConnector.registerCapabilities` 临时注释 `supportAlterFieldAttributesFunction` 或误注册 `supportDropFieldFunction`，确认能力契约测试失败并还原

**Dependencies：** T06\
**Files likely touched：**
- `main/service/PaimonService.java`（修改，薄接缝）
- `main/PaimonConnector.java`（修改，注册 3 个回调与薄委托）
- `test/ddl/PaimonConnectorSchemaEvolutionCapabilitiesTest.java`（新增）

**Estimated scope：** Medium (3 files)

---

### Task 8 (T08): 真实本地 Paimon 1.3.2 端到端集成测试（3 类事件、Drain、重放幂等、策略切换）

**Description：** 基于 JUnit `@TempDir` 与真实本地 `PaimonService` / `PaimonConnector` / Apache Paimon 1.3.2 `FileSystemCatalog` 编写端到端物理表测试，完整覆盖“缓冲旧行未提交 → 触发 DDL → 写入新行 → 物理扫描回读”全链路，验证 3 类事件、复合属性、崩溃重放幂等以及 `FAIL`/`SKIP` 节点级与表级策略切换。

**Reference Code & Evidence（参考代码与证据）：**
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaEvolutionUtil.java` (`L79-103, L214-240`)：真实读表时按 `fieldId` 映射重命名列、历史缺失新列返回 `null`、类型扩宽按 `CastFieldGetter` 转换历史 Parquet/ORC 数据。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/table/sink/TableWriteImpl.java` (`L84-91, L184-208`)：新 `PaimonTableWriteContext` 绑定新 `RowType` 与 `notNullFieldIndex`。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/catalog/CachingCatalog.java#alterTable` (`L207-213`)：验证同一 `Catalog` 实例下 `alterTable` 后 `getTable` 立即返回 `schemaId + 1`。
- `tapdata:HazelcastTargetPdkDataNode.java` (`L847-858, L948-953`)：按引擎真实入参构造测试事件（含 `dataTypeChange.before` 故意传入源库类型字符串 `"varchar(50)"` 甚至 `null`）。

**Acceptance criteria：**
- [x] `TapNewFieldEvent`（单列 & 多列，含 `NOT NULL`、注释、默认值、主键标记）：未提交旧行在 DDL 前落盘（snapshot 增长 + `flushOffsetCallback` 触发），新列可空落地，新旧行回读历史行新列为 `null`、新行值精确一致（AC-03）
- [x] `TapAlterFieldNameEvent`：重命名普通列后历史行与新行均通过新列名精确回读，且表 `fieldId` 保持一致（AC-04）
- [x] `TapAlterFieldAttributesEvent`：实测 `INT -> BIGINT`、`VARCHAR(20) -> VARCHAR(100)`、`DECIMAL(10,2) -> DECIMAL(18,4)`、`NOT NULL -> NULL`、`comment` 变更及 `VARCHAR(50) -> VARCHAR(20)` / `STRING -> VARCHAR(20)` 超集无操作不截断历史 40 字符超长值（AC-05）
- [x] `primaryChange` 在 `FAIL` 和 `SKIP` 下均不抛错、不增加 `schemaId`、不关闭活跃 writer（AC-06）
- [x] 重放幂等实测：重复 `ADD`、先 `ADD c INT` 再 `ALTER c BIGINT` 后按序重放两者、重复 `RENAME a -> b` 均幂等通过且数据完整；冲突重放按 `FAIL`/`SKIP` 行为正确（AC-07）
- [x] `incompatibleDdlPolicy` 节点级 `FAIL`/`SKIP` 与 `tableConfig` 单表覆盖均实测通过（AC-02, AC-05）

**Verification：**
- [x] `TEST PaimonSchemaEvolutionIntegrationTest` 全绿

**Dependencies：** T07（可与 T09 并行）\
**Files likely touched：**
- `test/ddl/PaimonSchemaEvolutionIntegrationTest.java`（新增）

**Estimated scope：** Small (1 file)

---

### Task 9 (T09): 5 种分桶模式与 `_hash_key` 合成主键表端到端演进回归测试

**Description：** 针对 `paimon-plus-connector` 全部 5 种 Paimon 1.3.2 分桶模式（`HASH_FIXED` 主键表 & 无主键固定桶表、`HASH_DYNAMIC`、`KEY_DYNAMIC`、`POSTPONE_MODE`、`BUCKET_UNAWARE`）与 `_hash_key` 合成主键表（源主键 > 5 列）及 `rowkind.field` / `record-level.time-field` 特殊配置表，编写真实本地 Paimon 1.3.2 端到端写 → DDL → 写 → 回读测试，验证无路由破坏、无旧 writer 错位、无 spill/RocksDB 租约泄漏。

**Reference Code & Evidence（参考代码与证据）：**
- `PaimonWriteSemanticContractResolver.java#deriveBucketMode` (`L323-351`)：5 种 `BucketMode` 精确推导条件。
- `paimon@1.3.2:paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java` (`L375, L419-420, L699-800`)：Paimon 1.3.2 漏检无主键固定桶 `bucket-key` 类型变更、`applyRenameColumnsToOptions` 漏处理 `rowkind.field`/`record-level.time-field`。
- `PaimonService.java` (`L731-753, L1663-1699, L2197-2221`) & `PaimonSyntheticHashKey.java` (`L22-108`)：`_hash_key` 合成主键表依赖源主键按字母排序编码及类型 tag。
- `REVIEW-paimon-1.3.2-tapdata-2026-11-18.md`（五种桶模式与 `PaimonTableWriteContext` 审查基线）：`POSTPONE_MODE`（虚拟桶 -2）与 `KEY_DYNAMIC`（RocksDB `GlobalIndexAssigner`）在 DDL 关闭重建后的资源清理与读写一致性。

**Acceptance criteria：**
- [x] 5 种桶模式（`HASH_FIXED` 主键、`HASH_FIXED` 无主键固定桶、`HASH_DYNAMIC`、`KEY_DYNAMIC`、`POSTPONE_MODE`、`BUCKET_UNAWARE`）均完成“写旧行 → `ADD` + `RENAME` + `ALTER` → 写新行 → 回读/快照校验”全绿，且 `close()` 后无残留活跃 lease 或 `unsafeResourceOwners`（AC-08）
- [x] 无主键固定桶表修改 `bucket-key` 列类型或重命名在 `FAIL` 下被连接器前置阻断（不会漏进 Paimon 1.3.2 破坏分桶路由）；`SKIP` 下跳过且保持原分桶路由
- [x] `_hash_key` 合成主键表（6 列主键）：普通列 `ADD`/`RENAME`/`ALTER` 后旧行 UPDATE/DELETE 仍准确命中 `_hash_key`；对源主键列执行 `RENAME` 或不兼容 `ALTER` 在 `FAIL` 下被阻断（AC-08）
- [x] 含 `rowkind.field` 或 `record-level.time-field` 的表：禁止重命名或改为不合法类型（`FAIL` 阻断、`SKIP` 跳过），不触发 Paimon `SchemaValidation` 崩溃

**Verification：**
- [x] `TEST PaimonSchemaEvolutionBucketAndHashKeyIntegrationTest` 全绿

**Dependencies：** T07（可与 T08 并行）\
**Files likely touched：**
- `test/ddl/PaimonSchemaEvolutionBucketAndHashKeyIntegrationTest.java`（新增）

**Estimated scope：** Small (1 file)

---

### Checkpoint C（T07–T09 之后）
- [x] `PACKAGE` 全量常规回归与打包全绿（记录总测试数、0 失败、0 错误，仅允许既有外部 RustFS 跳过）
- [x] 核实 `PaimonService.java` 新增代码保持薄接缝（无 DDL 业务规则侵入）
- [x] 逐条核对 AC-01 至 AC-09 均有自动化测试证据

---

## Phase 4：文档同步与收尾验收（T10）

### Task 10 (T10): 同步三语连接器文档与 Spec 实现记录

**Description：** 在 `paimon_en_US.md`、`paimon_zh_CN.md`、`paimon_zh_TW.md` 中补充 Paimon Plus 目标端 Schema Evolution 的支持范围（3 类事件）、不支持项（删列、在线改主键）、`incompatibleDdlPolicy` 节点配置说明与限制提示；在 `SPEC-paimon-schema-evolution.md` 补录实现状态与最终测试基线数据，并执行最终全量回归与 `git diff --check`。

**Reference Code & Evidence（参考代码与证据）：**
- `res/docs/paimon_en_US.md`、`res/docs/paimon_zh_CN.md`、`res/docs/paimon_zh_TW.md`：现有用户文档结构与术语约定。
- `res/spec.json` (`L732-932`)：确保三语用户文档中配置名称、枚举值与默认值与 `spec.json` 完全一致。

**Acceptance criteria：**
- [x] 三语文档均准确说明 3 类支持事件、不删列、主键变更仅警告、`incompatibleDdlPolicy`（`FAIL`/`SKIP`，默认 `FAIL`）及重放幂等与 `SKIP` 后 DML 行为提示
- [x] `PACKAGE` 全量回归与 `git diff --check` 全部通过
- [x] 确认未触碰 `connectors/paimon-plus-connector` 之外的任何代码与他人工作区文件

**Verification：**
- [x] `PACKAGE` 全绿
- [x] `git diff --check` 无输出
- [x] `git status -sb` 确认变更范围严格限定在模块内计划路径

**Dependencies：** T08、T09\
**Files likely touched：**
- `res/docs/paimon_en_US.md`（修改）
- `res/docs/paimon_zh_CN.md`（修改）
- `res/docs/paimon_zh_TW.md`（修改）
- `src/doc/specs/SPEC-paimon-schema-evolution.md`（更新实现状态与测试结果）

**Estimated scope：** Medium (4 files)

---

### Checkpoint D（Complete）
- [x] AC-01 至 AC-09 全部通过并记录命令与测试数
- [x] 所有核心任务的变异检验均已执行并还原
- [x] `PACKAGE` 全绿、`git diff --check` 干净，等待人工评审与合入


---

## 执行记录与提交哈希汇总（2026-11-29）

| 任务 | 提交哈希 | 实测结果与变异检验 |
| --- | --- | --- |
| Spec/Plan/Todo | `6d57f2d8` | 3 份文档，24 个 Paimon 1.3.2 文件与相对链接校验通过 |
| T01 | `e5757547` | `PaimonIncompatibleDdlPolicyTest`(5) + `PaimonConfigTest`(42) + `PaimonSpecTest`(11) = 58 通过；变异（关闭 `tableConfig` 校验）检出并还原 |
| T02 | `dc7a6c70` | `PaimonTableKeyRolesTest`(5) 通过；变异（关闭 `bucketKeys` 保护）检出并还原 |
| T03 / Checkpoint A | `08d8bded` | `PaimonTypeEvolutionCompatibilityTest`(5)，Checkpoint A 15/15 通过；双变异（关闭 `CastExecutors` 门禁与 `DECIMAL` 整数位校验）均检出并还原 |
| T04 | `52f5a96f` | `PaimonSchemaEvolutionPlannerTest`(5) 通过；双变异（关闭 `NOT NULL` 放宽与 `RENAME` 重放分支）均检出并还原 |
| T05 | `70aecf1c` | `PaimonSchemaEvolutionAttributesPlannerTest`(5) + `PaimonSchemaEvolutionPlannerTest`(5) = 10 通过；双变异（`keepNullability=false` 与关闭 `FAIL` 原子性）均检出并还原 |
| T06 / Checkpoint B | `d73b3460` | Checkpoint B 6 个测试类 30/30 通过；变异（绕过纯主键变更短路）检出并还原 |
| T07 | `f516890c` | `PaimonConnectorSchemaEvolutionCapabilitiesTest`(2) + 既有 DDL 回归（`PaimonServiceTableDdlCacheInvalidationTest`(8)、`PaimonServiceDdlCompactionFailureTest`(1)、`PaimonServiceSyncStopIntegrationTest`(2)）通过；变异（注释 `supportAlterFieldAttributesFunction`）检出并还原 |
| T08 | `1aa1316d` | `PaimonSchemaEvolutionIntegrationTest`(5) + `PaimonTableKeyRolesTest`(6) = 11 通过（真实本地 Paimon 1.3.2 端到端，并修复 `TapTable#primaryKeys` 空 `primaryKeyPos` NPE） |
| T09 | `1eea03e2` | `PaimonSchemaEvolutionBucketAndHashKeyIntegrationTest`(4) 通过（覆盖全部 5 种分桶模式、无主键固定桶 `bucket-key`、`_hash_key` 6 列主键、`rowkind.field` 与 `record-level.time-field`） |
| T10 / Checkpoint C & D | `cdd089d3` | 三语文档更新；模块全量常规 `clean package` **1,398 项通过，0 失败、0 错误、0 跳过**（耗时 2m06s） |
| Code Review 修复 | `2b52d9c9` | 修复独立五维度审查全部 1 Critical + 4 Required + 高价值 Consider 项；`_hash_key` 重命名后 `TapTable` 变异检出并还原；终验全量 `clean package` **1,405 项通过，0 失败、0 错误、0 跳过**（耗时 2m07s） |
