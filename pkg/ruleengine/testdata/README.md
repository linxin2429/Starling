# 规则运行时一致性向量

[运行时设计第 9 节](../../../docs/design/rule-runtime.md)约定纯内核、PG 加 Valkey 和独立 bbolt 测试宿主使用相同的版本、输入和期望决定。样本只含固定测试数据。独立宿主用于检查事务与重启语义，P8 再交付离线部署。

## 读取样例

从 `pkg/ruleengine/ruletest` 调用 `Load(t)`，按每组的 `Initial` 和 `Steps` 顺序提交。对每一步调用 `step.Check(t, decision)`，并另外检查持久状态、动作与待办。期望值由 `v1/hold.json` 的 `Want` 明确给出，加载器只将序号、相对时刻和枚举展开为类型化结构。

- 所有时刻相对 `Base`，单位为毫秒。零表示未设置，负值用于验证生效边界。初始修订和代次为十进制整数，不能经浮点数中转。
- `Now` 是宿主的提交时刻。观测按 `Sample` 取采样时刻，按 `Now` 取平台接收时刻。唤醒按 `Fire` 和 `Generation` 标识。同刻按数组次序决胜。
- `Queue`、`First`、`Last` 按组内下标从 1 引用输入。`Eval` 依次记录进入和退出判定。`Ignore` 表示没有候选，`Unchanged` 表示仍需记录决定但不得改动检查点。
- 每次提交的 MID 唯一。不同 MID 可以重复唤醒同一代次。相同 MID 的重投由存储适配器额外注入并在调用内核前去重。

| 向量 | 核对重点 |
|---|---|
| `v8_integer_boundary` | 跨越 2 的 53 次方的连续修订、重复到期、唯一开警与恢复 |
| `v10_equal_cutoff` | 定时积压，恰在原截止加乱序预算时收到低温，等待被取消 |
| `v10_late_after_backlog` | 接收再晚 1 毫秒，低温被判迟到，原等待触发一次 |
| `v5_conflicting_samples` | 同一毫秒不同读数的判定为未知 |
| `v5_cancel_and_filter` | 模拟和补传不取消等待，实时回落取消等待 |
| `v11_independent_recovery` | 新状态段只继承可能活动的事实，靠新证据确认恢复 |

`v1/snapshot.json` 和 `v1/cursor.json` 保存第一组第 3 步的规范正文。测试按固定版本前缀和 SHA-256 摘要恢复完整存档，逐字节验证后继续处理重复唤醒和动作回执。修改存档格式时保留已有向量，并为新格式新增版本目录及读取兼容或显式重建测试。

## 分别运行

从仓库根目录运行以下命令。PG 加 Valkey 的用例由 testcontainers 创建隔离依赖，需本机 Docker 可用。

```sh
(cd pkg && go test -race ./ruleengine/ruletest)
(cd services/rule && go test -race -tags integration -run '^TestWorkflowIntegration$/^goldenFlow$' ./internal/data/workflow)
(cd test && go test -race -tags integration -run '^TestBolt' ./integration/p3)
```
