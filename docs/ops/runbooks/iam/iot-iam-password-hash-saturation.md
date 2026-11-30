# Runbook：IotIamPasswordHashSaturation

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamPasswordHashSaturation`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）argon2id 并发面板 |
| 关联 SLO | 无（会连带影响 [登录延迟 SLO](iot-iam-login-latency-budget-burn.md)） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamPasswordHashSaturation
  expr: |
    max by (instance) (iot_iam_password_hash_inflight)
      / max by (instance) (iot_iam_password_hash_max_concurrency) >= 0.8
  for: 5m
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam argon2id 并发接近上限"
    description: "实例 {{ $labels.instance }} 的 argon2id 并发占用率为 {{ $value | humanizePercentage }}（password.max_concurrency），已持续 5 分钟；超出上限的请求排队并在 queue_timeout 后返回 UNAVAILABLE"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-password-hash-saturation.md"
```

## 2. 含义

- 触发条件：某个实例并发中的 argon2id 计算数达到配置上限（`iot_iam_password_hash_max_concurrency`，即 `password.max_concurrency`，默认 2 × GOMAXPROCS）的 80% 以上，持续 5 分钟。
- 阈值依据：argon2id 经信号量限制并发（每次约 19 MiB 内存、30～50ms·核）；排队超过 `password.queue_timeout`（默认 2 秒）的请求返回 `UNAVAILABLE`，用于防止内存耗尽（设计 §14）。占用率持续偏高说明即将开始拒绝登录。
- 常见原因：登录高峰超出副本容量；暴力破解或撞库（每次尝试都执行一次 argon2id，不存在的账号也一样）；改密或重置口令时逐个比对历史哈希（最多 24 次 argon2id）；CPU 配额被压缩导致单次哈希变慢。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 全平台的登录、过期改密、本人改密、重置口令变慢，排队超时返回 `UNAVAILABLE` | `iot_iam_login_attempts_total{result="unavailable"}` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 控制台与集成客户端登录失败 | 登录 SLO 燃烧率 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"登录量是否异常升高"}
  B -->|是| C{"失败占比高吗"}
  C -->|是| D["按 IotIamLoginFailureSpike 处置攻击"]
  C -->|否| E["正常高峰<br/>扩容副本"]
  B -->|否| F{"单次哈希耗时是否变长"}
  F -->|是| G["检查 CPU 限流与节点争用"]
  F -->|否| H["检查改密 / 重置口令的调用量"]
```

1. **确认范围**：

   ```promql
   iot_iam_password_hash_inflight
   iot_iam_password_hash_max_concurrency
   sum by (result) (rate(iot_iam_login_attempts_total[5m]))
   histogram_quantile(0.99, sum by (le, op) (rate(iot_iam_password_hash_duration_seconds_bucket[5m])))
   sum by (grpc_method) (rate(grpc_server_handled_total{grpc_service=~"iot.iam.v1.(AuthService|AccountService|UserService)"}[5m]))
   ```

2. **资源**：

   ```promql
   rate(process_cpu_seconds_total{service="iam"}[5m])
   process_resident_memory_bytes{service="iam"}
   ```

3. **追踪定位**（Tempo）：

   ```traceql
   { resource.service.name = "iam" && name = "iam.Login" && duration > 500ms }
   ```

4. **检查实例**：本地 `make ps` 与 `make logs S=iam`；容器环境检查 CPU 限流（cgroup throttling）与节点负载。

## 6. 处置

### 6.1 缓解

- 正常高峰：增加 iam 副本数。iam 无状态，可直接水平扩展；确认 PostgreSQL 连接余量（每副本 app 池 20 + DEK 池 4）。
- 攻击流量：按 [IotIamLoginFailureSpike](iot-iam-login-failure-spike.md) 在入口限流或封禁来源。
- 不要调高 `password.max_concurrency` 超过内存允许的范围：每个并发约 19 MiB，上限 8 时约 152 MiB（设计 §12）。

### 6.2 修复

- 调整副本数与每副本 CPU 配额，使峰值占用率低于 60%；P5 压测后按「单次 ≤ 100ms」复核 argon2id 参数。

### 6.3 回滚

- 若由 iam 发布（例如提高了 argon2id 参数）引起，回滚应用版本或恢复参数；已按新参数哈希的口令在登录成功时按 `NeedsRehash` 自动改写，不需要数据修复。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | 4 小时内未缓解，或已出现 `unavailable` 登录 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | 需要调整容量规划或 argon2id 参数 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 关闭告警前确认占用率持续 30 分钟低于 80%。
- 把峰值、副本数与 CPU 配额写入容量记录（设计 §12）。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §12（容量）、§14（口令与哈希）、§15
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md)
