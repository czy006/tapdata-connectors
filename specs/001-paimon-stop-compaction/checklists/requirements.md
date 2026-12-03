# Specification Quality Checklist: Paimon 快速停机与安全恢复

**Baseline**: Tapdata Connectors `develop@eec0f02c247a2d82d2712c4f12c4d6a3e999eb91` · Apache Paimon `release-1.3.2@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`
**Feature**: [Spec](../spec.md) · [Plan](../plan.md) · [技术依据](../research.md) · [Data Model](../data-model.md) · [契约](../contracts/connector-config-and-stop-contract.md) · [Tasks](../tasks.md) · [验收](../quickstart.md)

## 第一性原理与五维审查闭环项

- [x] **无静默丢数与无重复写**：`SUCCESS_REPLAY_REQUIRED` 显式排除含未提交 `INITIAL_SYNC` 缓冲行（对齐宿主 `HazelcastTargetPdkBaseNode.java:2114-2126` 提前落库表完成位点行为）及同源流非幂等追加/无序聚合表已提交的场景。
- [x] **无 `DROP TABLE` 永久死锁与无 `Catalog` 泄漏**：针对 Paimon `1.3.2` `AsyncPositionOutputStream.java:83-106, 199-229` 中断漏发 `EndEvent` 缺陷，通过 `CatalogContext` `preferIOLoader` 的 `GuardedPositionOutputStream` 在本地压缩与 `writer.close()` 退出且在途 `write/flush` 归零后主动封闭并幂等代关底层流，确定性推进 `pathOutputProof -> QUIESCENT`。
- [x] **全终态按表释放与未决提交保锁**：`FAILED`（含现场 `AbstractFileStoreScan.plan` 写中断停机）同样在返回前释放已证表写入 owner；而截止后异常退出的未决直接提交（`pendingCommits` 非空、宿主已调 `pdkStateMap.reset()`）严格保持 `UNPROVEN` 禁止自动解锁。
- [x] **无线程池单线程退化与无跨加载器泄漏**：后台双池使用 `core=max>=2 + allowCoreThreadTimeOut(true)`；进程级写入 owner 与 `DROP` 门禁采用 `System.getProperties()` 纯 JDK 核心类型承载，零连接器自定义类引用。
- [x] **源码引用与模型映射完备**：全部关键机制均附带精确 Paimon `release-1.3.2`（`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`）、连接器与宿主源码位置；`data-model.md` 18 项受约束字段 100% 映射至 `tasks.md`（`T001`~`T026`）。

## 待实施后运行验收

- [ ] V02 至 V05 的新增和迁移用例在实现后通过。
- [ ] V06 全模块对照 V01 基线通过，记录异常和跳过项。
- [ ] V07 在 Engine 验证真实任务暂停、立即恢复、删表保护与恢复放行、位点一致性和 Spill 回收。
