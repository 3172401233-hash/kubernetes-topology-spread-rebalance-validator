# kubernetes-topology-spread-rebalance-validator

Starting snapshot for the Kubernetes topology spread rebalance task.

## 概述

事务化的 Kubernetes 拓扑分布重平衡校验器，覆盖集群缩容、节点回调、滚动更新与重平衡并发场景。核心保证：

- 可调度容量、拓扑分布、预留容量始终来自同一已提交视图，旧节点/旧 Pod/旧预留不与新代次重复计数。
- 节点身份按 `uid#generation` 区分，标签复用不会重复统计拓扑域。
- 本地卷 Pod 钉在节点 `uid`，缩容/重平衡失败完整回滚，不产生无副本、不可调度或无归属 Pod。
- 已满足 `maxSkew` 的 Pod 不会被迟到状态反复迁移。

## 验收 SLO

| 指标 | 目标 |
| --- | --- |
| 收敛时间 | ≤ 5 秒 |
| 迁移期可用容量跌幅 | ≤ 10% |
| 正常调度吞吐 | ≥ 基线 80% |
| 调度 P99 延迟增幅 | ≤ 15% |
| 拓扑/Pod/预留/账本内存 | 全部有硬上限 |
| 未受影响可用区 | 零迁移 |

## 运行

```bash
npm test   # 完整测试套件（单元 + 场景 + SLO）
npm start  # 并发场景与性能基准报告
```

设计细节见 [DESIGN.md](DESIGN.md)。
