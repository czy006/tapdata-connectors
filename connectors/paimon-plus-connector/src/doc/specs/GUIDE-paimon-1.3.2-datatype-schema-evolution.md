# Apache Paimon 1.3.2 数据类型 Schema Evolution 指南（Paimon Plus 连接器）

> **关联规范**：[SPEC-paimon-schema-evolution.md](SPEC-paimon-schema-evolution.md)\
> **核心实现**：[PaimonTypeEvolutionCompatibility.java](../../main/java/io/tapdata/connector/paimon/ddl/PaimonTypeEvolutionCompatibility.java)、[PaimonTableKeyRoles.java](../../main/java/io/tapdata/connector/paimon/ddl/PaimonTableKeyRoles.java)、[PaimonSchemaEvolutionPlanner.java](../../main/java/io/tapdata/connector/paimon/ddl/PaimonSchemaEvolutionPlanner.java)、[PaimonDataTypeConverter.java](../../main/java/io/tapdata/connector/paimon/schema/PaimonDataTypeConverter.java)\
> **源码核对基线**：Apache Paimon `release-1.3.2`（`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`）、TapData Engine（`65add935fdee7fa6bccb5abfb85555b973d69697`）

---

## 1. Paimon 1.3.2 类型演进底层机制与原生陷阱

### 1.1 写时定型、读时强转

Apache Paimon 的 Schema Evolution **不会重写历史 Parquet / ORC 数据文件**：

1. **写入时**：每个数据文件在 `DataFileMeta` 中记录写入时对应的 `schema-id`，每个列拥有全局递增且永不复用的 `fieldId`（`SchemaManager.java:324-325`）。
2. **变更时**：`Catalog#alterTable` 通过 `SchemaManager#commitChanges` 原子生成新版本文件 `schema-(id+1)`，保留列原有的 `fieldId`（`SchemaManager.java:390-397, 448-457`）。
3. **读取时**：`SchemaEvolutionUtil#createCastFieldGetterMapping`（`L214-240`）按 `fieldId` 将历史文件列对齐到当前表 Schema；若历史文件列类型与最新表类型不一致，则通过 `CastExecutors` 在**读时动态转换**每个字段值。

```mermaid
flowchart LR
    OldFile["历史数据文件 (schema-0, fieldId=3, INT)"]
    NewFile["新写入数据文件 (schema-1, fieldId=3, BIGINT)"]
    Meta["最新表元数据 (schema-1, fieldId=3, BIGINT)"]
    Evo["SchemaEvolutionUtil (按 fieldId 对齐)"]
    Cast["CastExecutors 读时转换 (INT -> BIGINT)"]
    Read["下游查询结果 (统一 BIGINT)"]

    OldFile --> Evo
    NewFile --> Evo
    Meta --> Evo
    Evo --> Cast --> Read
```

### 1.2 为什么不能直接依赖 Paimon 1.3.2 原生 `SchemaManager` 门禁

经逐行核对 Paimon `release-1.3.2` 源码，`CoreOptions.DISABLE_EXPLICIT_TYPE_CASTING`（`disable-explicit-type-casting`）**默认为 `false`**（`CoreOptions.java:1897-1903`），导致 `SchemaManager#generateTableSchema`（`L438-447`）原生放行大量**读时有损或直接崩表**的类型变更：

| 危险变更示例 | Paimon 1.3.2 原生 `alterTable` 行为 | 真实后果与源码位置 |
| --- | --- | --- |
| `BIGINT -> INT` | **允许提交** | 读时执行 `Number::intValue`（`NumericPrimitiveCastRule.java:49-50`），历史超出 32 位的值静默溢出成错误数字。 |
| `STRING -> INT` | **允许提交** | 读时执行 `BinaryStringUtils::toInt`（`StringToNumericPrimitiveCastRule.java:50-51`），历史表只要存在 `"abc"` 等非数字文本，所有读取直接抛 `NumberFormatException` 崩溃。 |
| `DECIMAL(18,4) -> DECIMAL(10,2)` | **允许提交** | 读时调用 `Decimal.fromBigDecimal`（`Decimal.java:182-186`），小数位执行 `HALF_UP` 舍入，整数位超限时静默返回 `null`。 |
| `VARCHAR(50) -> VARCHAR(20)` / `STRING -> VARCHAR(20)` | **允许提交** | 读时调用 `BinaryStringUtils.toCharacterString`（`L360-371`），历史超长字符串静默截断为前 20 字符。 |
| `TIMESTAMP(6) -> TIMESTAMP(3)` / `TIMESTAMP -> DATE` | **允许提交**（甚至在隐式规则中放行） | 读时截断亚毫秒或丢失时分秒（`TimestampToTimestampCastRule.java:72-76`、`DataTypeCasts.java:156`）。 |

### 1.3 连接器四分类决策 + 双门禁模型

为兼顾湖表数据保真与 CDC 链路可用性，[PaimonTypeEvolutionCompatibility.java](../../main/java/io/tapdata/connector/paimon/ddl/PaimonTypeEvolutionCompatibility.java) 在 Paimon 原生门禁之上叠加无损白名单，将所有类型变更归入 4 类决策：

| 决策枚举 | 判定条件 | 连接器行为 |
| --- | --- | --- |
| `IDENTICAL` | 忽略可空性后物理 Paimon 类型完全相等 | 静默跳过（不发 `alterTable`，不关闭活跃 writer） |
| `SUPERSET_NOOP` | 当前 Paimon 变长类型已严格覆盖请求类型（如 `STRING -> VARCHAR(20)`、`VARCHAR(50) -> VARCHAR(20)`、`BYTES -> VARBINARY(16)`） | 记录 `[paimon-ddl]` 日志并跳过，保持原宽列不截断历史数据 |
| `COMPATIBLE_WIDEN` | 同时满足：(1) 命中连接器无损扩宽白名单；(2) Paimon `DataTypeCasts.supportsCast(src, tgt, !disableExplicit)` 为真；(3) Paimon `CastExecutors.resolve(src, tgt) != null` | 先 drain 旧 Schema 缓冲 DML 并关闭旧 writer，再下发 `SchemaChange.updateColumnType(col, target, true)`（`keepNullability=true`） |
| `INCOMPATIBLE` | 不满足上述三类的所有变更（缩窄、跨族不可逆、定长补齐、Paimon 无对应 `CastRule` 等） | 受目标节点 `incompatibleDdlPolicy` 控制：默认 `FAIL` 抛 `PaimonSchemaEvolutionException` 阻断；选 `SKIP` 记警告跳过 |

---

## 2. 分类型族完整 Schema Evolution 矩阵

### 2.1 整数家族（`TINYINT` / `SMALLINT` / `INT` / `BIGINT`）

| 当前 Paimon 类型 | 目标 Paimon 类型 | 决策 | 依据与说明 |
| --- | --- | --- | --- |
| `TINYINT` | `SMALLINT`、`INT`、`BIGINT` | `COMPATIBLE_WIDEN` | 严格无损整数扩宽（`DataTypeCasts.java:120-139`）。 |
| `SMALLINT` | `INT`、`BIGINT` | `COMPATIBLE_WIDEN` | 严格无损整数扩宽。 |
| `INT` | `BIGINT` | `COMPATIBLE_WIDEN` | 严格无损整数扩宽。 |
| `TINYINT` / `SMALLINT` / `INT` | `DOUBLE` | `COMPATIBLE_WIDEN` | IEEE-754 `DOUBLE` 53 位尾数可精确表示全部 32 位整数。 |
| `TINYINT` / `SMALLINT` / `INT` / `BIGINT` | `DECIMAL(p, s)` | `COMPATIBLE_WIDEN`（满足整数位要求） | 要求整数位数 `p - s >= 最大位数`：`TINYINT` 需 `>= 3`、`SMALLINT` 需 `>= 5`、`INT` 需 `>= 10`、`BIGINT` 需 `>= 19`。例：`INT -> DECIMAL(10,0)` 允许，`INT -> DECIMAL(9,0)` 或 `DECIMAL(10,2)` 拒绝。 |
| `BIGINT` | `DOUBLE` | `INCOMPATIBLE` | 绝对值超过 $2^{53}$ 的 64 位整数转 `DOUBLE` 会丢精度。 |
| `BIGINT -> INT` / `INT -> SMALLINT` / `SMALLINT -> TINYINT` | — | `INCOMPATIBLE` | 有损缩窄，读时静默溢出。 |

### 2.2 浮点与定点数（`FLOAT` / `DOUBLE` / `DECIMAL(p, s)`）

| 当前 Paimon 类型 | 目标 Paimon 类型 | 决策 | 依据与说明 |
| --- | --- | --- | --- |
| `FLOAT` | `DOUBLE` | `COMPATIBLE_WIDEN` | 32 位单精度扩 64 位双精度无损。 |
| `DECIMAL(p1, s1)` | `DECIMAL(p2, s2)` | `COMPATIBLE_WIDEN`（双单调不减） | 必须同时满足 `s2 >= s1`（小数位不减）且 `(p2 - s2) >= (p1 - s1)`（整数位不减）。例：`DECIMAL(10,2) -> DECIMAL(18,4)` 允许；`DECIMAL(10,2) -> DECIMAL(10,4)`（整数位 8→6）与 `DECIMAL(18,4) -> DECIMAL(18,2)`（小数位 4→2）均拒绝。 |
| `DOUBLE` | `FLOAT` | `INCOMPATIBLE` | 精度丢失且可能溢出为无穷。 |
| `FLOAT` / `DOUBLE` | `DECIMAL(p, s)` | `INCOMPATIBLE` | 二进制浮点转十进制存在舍入误差或超范围溢出。 |
| `DECIMAL(p, s)` | `FLOAT` / `DOUBLE` | `INCOMPATIBLE` | 十进制精确小数转浮点丢失精度。 |

### 2.3 字符串家族（`CHAR(n)` / `VARCHAR(n)` / `STRING`）

> 注：在 Paimon 1.3.2 中，`STRING` 等价于 `VARCHAR(Integer.MAX_VALUE)`。

| 当前 Paimon 类型 | 目标 Paimon 类型 | 决策 | 依据与说明 |
| --- | --- | --- | --- |
| `VARCHAR(n1)` | `VARCHAR(n2)`（`n2 > n1`）或 `STRING` | `COMPATIBLE_WIDEN` | 变长字符串扩长，无损。 |
| `CHAR(n1)` | `VARCHAR(n2)`（`n2 >= n1`）或 `STRING` | `COMPATIBLE_WIDEN` | 定长转不小于原长的变长，不截断不补空格（`BinaryStringUtils.java:360-371`）。 |
| `STRING` / `VARCHAR(n1)` | `VARCHAR(n2)`（`n2 < n1`） | `SUPERSET_NOOP` | 保留原宽列跳过 `alterTable`，避免读时截断历史超长数据。 |
| `CHAR(n1)` | `CHAR(n2)`（`n2 != n1`） | `INCOMPATIBLE` | `n2 > n1` 读时会右补空格改变语义，`n2 < n1` 会截断（`BinaryStringUtils.java:363-369`）。 |
| `VARCHAR(n)` / `STRING` | `CHAR(n)` | `INCOMPATIBLE` | 变长转定长会触发补空格或截断。 |
| `CHAR` / `VARCHAR` / `STRING` | 数值 / 日期 / 布尔 / 二进制 | `INCOMPATIBLE` | 历史非规范字符串会在读时抛解析异常导致读表失败。 |

### 2.4 二进制家族（`BINARY(n)` / `VARBINARY(n)` / `BYTES`）

> 注：在 Paimon 1.3.2 中，`BYTES` 等价于 `VARBINARY(Integer.MAX_VALUE)`。

| 当前 Paimon 类型 | 目标 Paimon 类型 | 决策 | 依据与说明 |
| --- | --- | --- | --- |
| `VARBINARY(n1)` | `VARBINARY(n2)`（`n2 > n1`）或 `BYTES` | `COMPATIBLE_WIDEN` | 变长二进制扩长，无损。 |
| `BINARY(n1)` | `VARBINARY(n2)`（`n2 >= n1`）或 `BYTES` | `COMPATIBLE_WIDEN` | 定长转不小于原长的变长，无补零无截断（`BinaryStringUtils.java:373-385`）。 |
| `BYTES` / `VARBINARY(n1)` | `VARBINARY(n2)`（`n2 < n1`） | `SUPERSET_NOOP` | 保留原宽列跳过 `alterTable`，避免读时 `Arrays.copyOf` 截断历史字节。 |
| `BINARY(n1) -> BINARY(n2)` 或 `VARBINARY -> BINARY` | — | `INCOMPATIBLE` | `Arrays.copyOf` 补零或截断会破坏原始字节长度。 |

### 2.5 日期与时间（`DATE` / `TIME(p)` / `TIMESTAMP(p)` / `TIMESTAMP_LTZ(p)`）

| 当前 Paimon 类型 | 目标 Paimon 类型 | 决策 | 依据与说明 |
| --- | --- | --- | --- |
| `TIMESTAMP(p1)` | `TIMESTAMP(p2)`（`0 <= p1 < p2 <= 6`） | `COMPATIBLE_WIDEN` | `TimestampToTimestampCastRule.java:72-76` 在精度不减时无损透传。 |
| `TIMESTAMP_LTZ(p1)` | `TIMESTAMP_LTZ(p2)`（`0 <= p1 < p2 <= 6`） | `COMPATIBLE_WIDEN` | 同上。 |
| `TIMESTAMP(p1) -> TIMESTAMP(p2)`（`p2 < p1`） | — | `INCOMPATIBLE` | `DateTimeUtils.truncate` 截断亚毫秒精度。 |
| `TIMESTAMP -> DATE` / `TIMESTAMP -> TIME` | — | `INCOMPATIBLE` | 丢失时间或日期部分（连接器主动拦截 Paimon 隐式放行）。 |
| `DATE -> TIMESTAMP` | — | `INCOMPATIBLE` | 隐式补零与时区语义变更。 |
| `TIME(0) -> TIME(3)` | — | `INCOMPATIBLE` | Paimon 1.3.2 `CastExecutors.java:44-87` **未注册 `TimeToTimeCastRule`**，`CastExecutors.resolve` 返回 `null`，被连接器第二道门禁精准拦截。 |

### 2.6 标量原语转 `STRING` 与复杂类型

- **标量原语 → 无上限 `STRING`**（覆盖 `BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL`、`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMP_LTZ`）：
  - 当目标表 `disable-explicit-type-casting = false`（Paimon 默认值）时 → `COMPATIBLE_WIDEN`（`DataTypeCasts.java:81-85` + `CastExecutors.java:56-61`）。
  - 当目标表显式设置 `disable-explicit-type-casting = true` 时 → `INCOMPATIBLE`（`DataTypeCasts.supportsCast(..., false)` 拒绝）。
  - 标量原语 → 定长 `VARCHAR(n)`（如 `INT -> VARCHAR(20)`）→ `INCOMPATIBLE`（避免格式化文本长度超限截断）。
- **复杂类型（`ARRAY` / `MAP` / `ROW` / `MULTISET` / `VARIANT` / `JSON`）**：
  - 本连接器在 [PaimonDataTypeConverter.java](../../main/java/io/tapdata/connector/paimon/schema/PaimonDataTypeConverter.java)（`L76-85`）中将所有复杂类型统一落为 JSON `STRING`，因此演进时按 `STRING` 规则处理（原生嵌套字段演进不在 V1 范围内）。

---

## 3. 特殊列角色对类型演进与重命名的叠加限制

即便某次类型变更本身属于 `COMPATIBLE_WIDEN`（例如 `INT -> BIGINT`），只要该列承担以下受保护角色（见 [PaimonTableKeyRoles.java](../../main/java/io/tapdata/connector/paimon/ddl/PaimonTableKeyRoles.java)），也会按不兼容变更拦截（仅 `IDENTICAL` 与 `SUPERSET_NOOP` 放行）：

| 列角色 | 类型演进限制 | 重命名限制 | 源码依据 |
| --- | --- | --- | --- |
| **分区键（`partitionKeys`）** | 禁止修改类型 | 禁止重命名 | Paimon 1.3.2 `SchemaManager.java:375, 419` 原生禁止。 |
| **物理主键（`primaryKeys`）** | 禁止修改类型 | 禁止重命名 | `SchemaManager.java:420` 禁止改类型；重命名同步阻断以保护路由与合并语义。 |
| **分桶键（`bucketKeys` / `bucket-key`）** | 禁止修改类型 | 禁止重命名 | Paimon 1.3.2 `UpdateColumnType` 漏检无主键固定桶 `bucket-key`，改类型会改变二进制哈希桶路由，由连接器补齐保护。 |
| **`_hash_key` 及其源主键列** | 禁止修改类型（未知源主键时 fail-closed） | 禁止重命名（同时核查 `before` 与 `after` 及宿主缓存 `primaryKeyMap`） | `PaimonService.java:1673-1675` 按源主键字典序排序后经 `PaimonSyntheticHashKey` 带类型 tag 算 MD5，重命名或改类型都会令历史主键失配；同时防 TapData 引擎先改内存 `TapTable` 导致的旁路。 |
| **`sequence.field`** | 允许保序数值扩宽（如 `INT -> BIGINT`）；**禁止转为字符类型** | 按 Paimon 支持 | 数值列转 `STRING` 会使合并比较从数值序（`10 > 9`）退化为字典序（`"10" < "9"`），导致旧数据覆盖新数据。 |
| **`rowkind.field`** | 必须保持字符类型（`CHARACTER_STRING`） | 禁止重命名 | `SchemaManager#applyRenameColumnsToOptions` 未同步改写 `rowkind.field`，重命名会触发 `SchemaValidation.java:227-233` 崩溃。 |
| **`record-level.time-field`** | 必须保持 `INT` / `BIGINT` / `TIMESTAMP` / `TIMESTAMP_LTZ` | 禁止重命名 | 同上，重命名或改非法类型会触发 `SchemaValidation.java:195-217` 崩溃。 |
| **`file-index.<type>.columns`** | 按常规类型规则 | 禁止重命名 | `SchemaManager#applyRenameColumnsToOptions` 未改写文件索引列配置，重命名会触发 `SchemaValidation` 报错（`FileIndexOptions.java:178-210`）。 |
| **系统保留名** | — | 新增/重命名目标不得命中 | 禁止使用 `_SEQUENCE_NUMBER`、`_VALUE_KIND`、`_LEVEL`、`rowkind`、`_ROW_ID`、`_KEY_*`（`SpecialFields.java:63-97`）及 `_hash_key`。 |

---

## 4. 关键工程实践与策略配合

1. **忽略 `dataTypeChange.before`，以 Paimon 实时 `TableSchema` 为唯一源类型**：
   TapData 引擎 `HazelcastTargetPdkDataNode#executeAlterFieldAttrFunction`（`L948-952`）仅将 `dataTypeChange.after` 映射为 Paimon 类型，`before` 可能是源库原始类型或 `null`，因此连接器一律读取实时 `TableSchema` 中的 `DataField.type()` 做比对。
2. **类型与可空性解耦（`keepNullability = true`）**：
   所有 `UpdateColumnType` 均使用 `SchemaChange.updateColumnType(fieldName, targetType, true)`（`SchemaManager.java:429-437`），避免类型扩宽误触 `DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL=true`；新增列统一强制放宽为可空（`SchemaManager.java:319-323`）。
3. **不向 Paimon 写入 `defaultValue`**：
   Paimon 1.3.2 读历史缺失列固定返回 `null`（`SchemaEvolutionUtil.java:222-223`），且写时 `DefaultValueRow` 会与连接器 `PaimonDmlImageValidator.java:252-255` 对 Deduplicate 表显式 `NULL` 更新的保护直接冲突；SQL 表达式默认值还会导致 `DefaultValueUtils.java:32-60` 抛错。因此新增列与属性变更中的默认值统一输出 `[paimon-ddl]` 警告并忽略。
4. **多步 DDL 崩溃重放幂等判断**：
   由于开启 `flush_offset_callback` 时 DDL 本身不立即推进位点（`HazelcastTargetPdkBaseNode.java:2128`），重启可能按序重放 `ADD c INT` → `ALTER c BIGINT`。重放校验 `isExistingCompatibleWithReplay(existing, replayed)` 仅当 `analyze(replayed, existing)` 为 `IDENTICAL` 或 `COMPATIBLE_WIDEN` 时放行（不放行 `SUPERSET_NOOP`，避免现有更窄列掩盖类型冲突）。
5. **目标节点开关 `incompatibleDdlPolicy`（`FAIL` / `SKIP`）**：
   - 默认 `FAIL`：遇物理/路由不兼容变更在修改 Paimon 元数据前整体原子拒绝（同事件中的安全子项如 `commentChange` 也不会半提交）并封锁写服务；
   - 选择 `SKIP`：跳过不兼容子项并记 `[paimon-ddl]` 警告（保留现有 Paimon 表结构与安全子项），若后续 DML 仍可写入旧宽类型（如 `BIGINT` 接收 `INT`，`STRING` 接收 `INT`）则继续无中断同步，无法写入的值由写入转换/校验层拦截，绝不静默写坏数据。

---

## 5. 常见上游 `ALTER TABLE` 行为对照表

| 上游变更示例（如 MySQL） | 映射后 Paimon 变更 | 默认 (`FAIL`) 结果 | `SKIP` 模式结果 |
| --- | --- | --- | --- |
| `ADD COLUMN age INT NOT NULL DEFAULT 0 COMMENT '年龄'` | `AddColumn("age", INT nullable, "年龄")` | 成功（自动放宽可空，警告忽略默认值） | 同左 |
| `MODIFY COLUMN qty BIGINT NULL COMMENT '数量'`（原 `INT NOT NULL`） | `UpdateColumnType("qty", BIGINT, keepNullability=true)` + `UpdateColumnNullability("qty", true)` + `UpdateColumnComment` | 成功（单次原子提交） | 同左 |
| `MODIFY COLUMN name VARCHAR(20)`（原 Paimon `VARCHAR(50)` 或 `STRING`） | `SUPERSET_NOOP`（无 `alterTable`） | 成功（跳过，不截断历史长串） | 同左 |
| `MODIFY COLUMN score INT`（原 Paimon `VARCHAR(50)`）+ 改注释 | `INCOMPATIBLE_TYPE_CHANGE` | 整条事件报错阻断（注释也不半提交） | 跳过改类型（保留 `VARCHAR(50)`），仅更新注释 |
| `MODIFY COLUMN id BIGINT`（`id` 为主键） | `ALTER_PRIMARY_KEY_TYPE_UNSUPPORTED` | 报错阻断 | 记警告跳过 |
| `ALTER TABLE t ADD PRIMARY KEY (...)`（纯主键变更） | `ALTER_PRIMARY_KEY_UNSUPPORTED` | **仅记警告跳过（不阻断）** | **仅记警告跳过（不阻断）** |
| `DROP COLUMN legacy_col` | 未注册 `DropFieldFunction` | 引擎记警告跳过（不删湖表列） | 同左 |
