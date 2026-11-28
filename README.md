# kubernetes-node-problem-detector-reconciler

协调节点 condition、旧事件和 Pod 影响。

针对 Node Problem Detector (NPD) 同时上报磁盘、内核、网络等多种问题、
同一节点存在多个 condition、且旧事件可能晚到的场景，提供纯内存的
condition 状态机和事件对账器（Python 3.8.2，仅标准库）。

## 不连接 Kubernetes

本项目**不连接 Kubernetes**：不依赖 `kubernetes` 客户端、不访问
API Server、不读写任何集群资源。所有输入（节点、问题事件、恢复事件、
租约、重启记录、Pod 列表）都是普通 Python 数据对象，由调用方构造；
输出（错误 condition、受影响 Pod、恢复顺序）也是纯内存结果，
方便单测和离线回放事件流。

## 设计

- `npd_reconciler/events.py` — 数据模型：`ProblemEvent`（问题/恢复事件，
  携带 `event_id`、时间戳、`boot_id`）、`RebootRecord`、`Lease`、`Pod`。
- `npd_reconciler/state_machine.py` — 每个 `(节点, condition 类型)` 一台
  独立状态机（`UNKNOWN / TRUE / FALSE`），多问题互不干扰：
  - **重复上报幂等**：相同 `event_id` 只生效一次；
  - **旧事件不倒退**：时间戳早于最后一次有效迁移的事件被丢弃，
    恢复后晚到的旧告警不会把 condition 再次置为 `True`。
- `npd_reconciler/reconciler.py` — `EventReconciler` 对账器：
  - **节点重启**：`apply_reboot` 重置该节点全部 condition 并记录恢复，
    重启前旧 `boot_id` 的事件一律丢弃；
  - **节点重建**：`rebuild_node` 清空 condition、驱逐 Pod、重置租约；
  - **租约过期**：`reconcile(now)` 时租约过期的节点 condition 视为
    `Unknown`，不计入错误 condition；
  - **输出**：`error_conditions`（错误 condition）、`affected_pods`
    （受影响 Pod 及其阻塞 condition）、`recovery_order`（按时间排序的
    恢复顺序，含恢复事件 / 重启 / 重建三种原因）。

## 用法

```python
from npd_reconciler import (
    ConditionStatus, ConditionType, EventReconciler, Pod, ProblemEvent,
)

r = EventReconciler()
r.register_node("node1", boot_id="boot-1", pods=[Pod("web", "node1")])
r.apply_events([
    ProblemEvent("e1", "node1", ConditionType.DISK_PRESSURE,
                 ConditionStatus.TRUE, 100.0, boot_id="boot-1"),
    ProblemEvent("e2", "node1", ConditionType.DISK_PRESSURE,
                 ConditionStatus.FALSE, 200.0, boot_id="boot-1"),
    # 晚到的旧告警（t=150 < 200）会被忽略，不会重新置 True
    ProblemEvent("e3", "node1", ConditionType.DISK_PRESSURE,
                 ConditionStatus.TRUE, 150.0, boot_id="boot-1"),
])
result = r.reconcile(now=300.0)
print(result.error_conditions)   # []
print(result.affected_pods)      # []
print(result.recovery_order)     # [DiskPressure @ 200.0]
```

## 测试

```bash
python -m unittest
```

覆盖：磁盘恢复、内核告警晚到（恢复后旧事件被忽略）、节点重启
（condition 重置、旧 boot_id 事件丢弃）、重复上报幂等、多问题共存与
独立恢复、节点重建、租约过期。
