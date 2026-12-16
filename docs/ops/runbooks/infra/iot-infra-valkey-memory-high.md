# Runbook：IotInfraValkeyMemoryHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraValkeyMemoryHigh`（与 `deploy/observability/prometheus/rules/infra.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | 本地全栈基础设施（`deploy/compose`），共用 Valkey 的全部写入方 |
| 严重级别 | warning（> 80%）/ critical（> 95%） |
| 负责人 | 平台基础设施组 |
| 值班组 | 本地开发环境不设值班，由使用者处理 |
| 看板 | Grafana「IoT 平台 / 基础设施」（UID `iot-infra`）；apigw 看板（UID `iot-apigw`）「Valkey 内存」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖，清理命令在本地全栈执行通过） |

## 1. 告警定义

```yaml
- alert: IotInfraValkeyMemoryHigh
  expr: |
    max by (instance) (redis_memory_used_bytes)
      / max by (instance) (redis_memory_max_bytes > 0) > 0.8
  for: 5m
  labels:
    severity: warning
    service: infra

- alert: IotInfraValkeyMemoryHigh
  expr: |
    max by (instance) (redis_memory_used_bytes)
      / max by (instance) (redis_memory_max_bytes > 0) > 0.95
  for: 5m
  labels:
    severity: critical
    service: infra
```

## 2. 含义

- 触发条件：Valkey 已用内存超过 `maxmemory` 的 80%（warning）或 95%（critical），持续 5 分钟。未设置 `maxmemory`（值为 0）的实例不参与计算。
- Valkey 配置为 `maxmemory-policy noeviction`（本地 512MB）：写满后**全部写入失败、读取仍然成功**，`redis_up` 不变，[IotInfraValkeyDown](iot-infra-valkey-down.md) 不会触发。
- 写满对 apigw 的影响最严重（设计 §12、§19 Q7）：吊销与 uv 事件写不进去、退避重投，期间新吊销的会话仍能通过 apigw（fail open，后端写方法由 iam 会话复核兜底）；幂等 acquire 与 nonce 返回 503；`reset-epoch` 也会失败。其他写入方（connector 会话、data-writer 最新值、iam 登录状态等）同样失败。
- 常见原因：某个写入方的键异常增长（未设 TTL、TTL 过长、键数暴涨）；apigw 的幂等记录（受全局预算限定，常驻量 ≤ 2 × `idempotency.global_budget`）；Valkey 规格偏小。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 写满后：吊销与停用不生效、已认证的写请求（幂等）与 AK/SK 请求 503 | `iot_apigw_state_store_errors_total{op="write"}` |
| 设备 | 写满后：设备上线（会话注册）、最新值写入失败 | connector / data-writer 日志 |
| 数据 | 写入失败的数据依赖各写入方的重试；apigw 的吊销事件在 NATS 中重投 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

本地开发环境不承诺响应时限；生产环境 warning 30 分钟内确认，critical 5 分钟内确认（[runbook 模板](../../../templates/runbook.md) 第 4 节）。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按 key 前缀统计内存"]
  B --> C{"增长来自哪个写入方"}
  C -->|"iot:apigw:idem:*"| D["幂等记录：可删除，只失去去重"]
  C -->|其他前缀| E["定位写入方缺陷或流量异常"]
  D --> F["释放后按 apigw 恢复顺序处理"]
  E --> F
```

1. **指标**：

   ```promql
   max by (instance) (redis_memory_used_bytes) / max by (instance) (redis_memory_max_bytes > 0)
   deriv(redis_memory_used_bytes[30m])
   sum by (result) (rate(iot_apigw_idempotency_requests_total{result="acquired"}[5m]))
   ```

2. **按前缀定位**（本地，default 用户；`--memkeys` 会遍历全部键，生产在副本上执行）：

   ```bash
   C="docker compose --project-directory deploy/compose --env-file deploy/compose/.env"
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" INFO memory | grep -E "used_memory_human|maxmemory_human|maxmemory_policy"'
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" --memkeys'
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" --scan --pattern "iot:apigw:idem:*" | wc -l'
   ```

## 6. 处置

### 6.1 缓解

- **apigw 的幂等记录占满**：删除 `iot:apigw:idem:*` 只会失去这些请求的去重，不影响安全状态：

  ```bash
  $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" --scan --pattern "iot:apigw:idem:*" --count 1000 \
    | xargs -r -n 500 valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" UNLINK'
  ```

  不要删除 `iot:apigw:{rev}:*` 与 `iot:apigw:tenant:states`（安全状态）。
- **其他写入方**：定位异常前缀后修复写入方（补 TTL、限流），必要时按该服务的 runbook 清理。
- **写满已经发生**：释放内存后，依次执行 apigw 的 `reset-epoch` 并回放吊销 DLQ（[IotApigwStateStoreUnavailable](../apigw/iot-apigw-state-store-unavailable.md) 第 6.1 节）。
- 本地可临时调大 `deploy/valkey/valkey.conf` 中的 `maxmemory` 后 `make up`。

### 6.2 修复

- 写入方缺陷按正常流程修复；容量不足时调整 Valkey 规格。共用 Valkey 的隔离方案（安全状态单独实例或各写入方的内存上限）由 P5 拓扑评审决定（apigw 设计 §19 Q7、附录 A G-N-9）。

### 6.3 回滚

- 由某个写入方的发布引起时回滚该服务。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 环境使用者 / 值班工程师 | 告警触发 | 当日（critical 立即） |
| 2 | 平台基础设施组 | 无法定位增长来源或需要扩容 | 下一个工作日（critical 1 小时内） |
| 3 | 写入方服务负责人 | 增长来自该服务 | 接到通知后 1 小时内响应 |

## 8. 事后

- 记录增长来源与释放量；确认使用率回落到 80% 以下。

## 9. 相关链接

- [apigw 设计](../../../design/apigw.md) §7.1（内存上限）、§12（Valkey 内存写满）、§19 Q7
- 关联告警：[IotInfraValkeyDown](iot-infra-valkey-down.md)、[IotApigwStateStoreUnavailable](../apigw/iot-apigw-state-store-unavailable.md)
- 告警规则文件：`deploy/observability/prometheus/rules/infra.rules.yaml`
