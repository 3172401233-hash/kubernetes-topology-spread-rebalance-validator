# 设计说明：拓扑分布重平衡事务校验器

## 1. 问题与不变量

集群缩容、节点回调与滚动更新并发时，调度器与重平衡器会基于各自缓存的节点标签和 Pod 状态生成互相冲突的迁移计划。本实现把所有决策收敛到一条不变量：

> 任何时刻被引用的可调度容量、拓扑分布、预留容量都必须来自同一个已提交视图（committed view），旧节点、旧 Pod、旧预留不能与新代次重复计数。

在此之上强制执行以下事务不变量：

1. 节点身份以 `uid#generation` 唯一标识，标签复用不会让同一域被重复计数。
2. 一个 Pod 同一时刻只能存在一个在途计划（单飞，single-flight）。
3. 本地卷 Pod 硬钉在卷所属节点 `uid` 上，只有显式 `reattach` 才能跟随节点代次。
4. 迁移/缩容失败整体回滚，不留下无副本、不可调度或无归属的 Pod。
5. 已满足 `maxSkew` 的 Pod 不会因迟到状态被再次迁移。

## 2. 模块结构

| 模块 | 职责 |
| --- | --- |
| `src/view.js` | 不可变 `View`、预计算拓扑/容量索引、有界 `ViewStore` 与墓碑记录 |
| `src/working-view.js` | 规划期间的私有可写副本，丢弃即回滚 |
| `src/planner.js` | 缩容、节点回调、滚动更新、重平衡四类意图的事务规划 |
| `src/engine.js` | 意图队列、CAS 提交、迁移账本、结算、收敛循环与 SLO 守门 |
| `src/scheduler.js` | 读已提交视图的快速调度路径，预留—绑定—释放 |
| `src/validator.js` | 提交门禁：容量、可用性预算、本地卷、AZ 稳定性、代次双计数 |
| `src/bounded-store.js` | 所有缓存与账本的真实内存上限 |
| `src/scenario.js` / `src/benchmark.js` | 并发故障场景与调度性能基准 |

## 3. 单一已提交视图

- `View` 在构造时一次性建立索引并 `Object.freeze`，索引包含节点、Pod、按 owner 的拓扑计数、已用容量与预留。
- `ViewStore.commit` 只接受单调递增版本号，旧版本进入有界历史；任何规划都从 `store.currentView` 读快照。
- 规划器在 `WorkingView`（深拷贝）上修改，校验通过后才由引擎用新版本号提交；校验失败直接丢弃工作副本，当前视图版本号不变。
- 节点墓碑进入独立的有界墓碑存储，代次复用通过 `uid#generation` 区分，`View` 构造器对重复活节点身份直接抛错。

## 4. 预留与单飞

- 预留带 `epoch`、`planId`、`podUid` 与目标 `nodeKey`，容量校验把已持有预留从节点可用容量中扣除，杜绝双重预订。
- 引擎维护 `inflight` 集合与迁移账本；规划器共享同一单飞集合，同一 Pod 不会被缩容、重平衡、滚动更新重复选择。
- 迁移结算后预留释放、账本置为 `complete`，Pod 的 `lastSettledAt` 与 `migrationCount` 更新，冷却期内不会再次迁移。

## 5. 本地卷与失败回滚

- 本地卷记录所属节点 `uid`；校验器发现 Pod 落在不同 `uid` 且无显式 `reattach` 时返回 `LOCAL_VOLUME_DETACHED`。
- 缩容目标仍承载本地卷 Pod 时，规划器产生 `LOCAL_VOLUME_PINNED` 阻塞并回滚整笔事务，节点保持 `live`。
- 可重试阻塞（容量不足、在途冲突、节点缺失）进入最多 4 次重试；不可重试阻塞落入 `failedIntents`，均不污染已提交视图。

## 6. 可用性与拓扑 SLO

- 每工作负载的不可用预算为 `ceil(desired * 0.1)`，迁移期间 Pod 仍在旧节点运行，只有 surge 切换或结算窗口计入不可用。
- 重平衡只挑选当前违反 `maxSkew` 且模拟后确实改善的 Pod，满足约束的 Pod 直接跳过。
- 校验器对比前后视图，任何迁出未受影响 AZ 的动作触发 `UNAFFECTED_AZ_MUTATION`。
- 收敛使用可注入时钟，迁移时长与 tick 均为确定性参数，`runToConvergence` 在超过 5 秒或最大 tick 时抛 `ConvergenceError`。

## 7. 调度性能

- 视图在提交时预计算 `spreadIndex`（owner → topologyKey → domain → count），调度热路径零中间 Map、零索引重建。
- 调度器在批量内增量维护节点预留负载与域计数，批量结束一次性提交，快速路径复杂度为 O(节点数 × 约束数)。
- 基准对相同决策做基线/受压配对测量，以各轮吞吐比与 P99 比的中位数判定 80% 吞吐与 15% P99 SLO，规避单次 GC 尖峰。

## 8. 内存上限

所有缓存、账本、视图历史、墓碑与预留都由 `BoundedStore` 承载，容量集中在 `src/constants.js` 的 `LIMITS`，超限按 FIFO 淘汰并计数，测试断言每个存储 `size <= capacity`。

## 9. 运行方式

```bash
npm test     # 29 个单元/场景/SLO 测试
npm start    # 打印并发场景与性能基准报告
```
