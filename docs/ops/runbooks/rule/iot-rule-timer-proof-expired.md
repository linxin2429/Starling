# Runbook · IotRuleTimerProofExpired

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleTimerProofExpired` |
| 所属服务 | `rule-eval` |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule`，面板「5 分钟新增到期证据过期阻断」 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列验证通过。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleTimerProofExpired
  expr: |
    sum by (reason) (
      (iot_rule_catalog_blocked_total{reason="TIMER_PROOF_EXPIRED"} > 0
        and on (job, instance) (
          time() - process_start_time_seconds >= 0 and time() - process_start_time_seconds < 300
        ))
      or increase(iot_rule_catalog_blocked_total{reason="TIMER_PROOF_EXPIRED"}[5m])
    ) > 0
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则等待缺少到期证据并已阻断"
    description: "近 5 分钟约有 {{ $value | humanize }} 次等待在原计划时刻 24 小时后仍无权威记录。保留原键与代次。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-timer-proof-expired.md"
```

## 2. 含义

已到原 `fire_at + 24h`，按原键查询 scheduler 仍返回 `NOT_FOUND`。规则服务将该代等待写为 `BLOCKED`，原因 `TIMER_PROOF_EXPIRED`，并关闭相关计时意图。尚在查证的 `TIMER_NOT_FOUND`、明确取消和内容冲突由各自路径处理。

监测最近 5 分钟的新增事件。启动不足 5 分钟的进程若首轮抓取已经出现正数，直接使用本进程计数。一次隔离就触发告警。增量归零只说明窗口内未再观测到新事件，原隔离项仍须逐项核实。

## 3. 影响

依赖该次唤醒的持续判断、延迟动作或后续分支无法自动继续。关闭后的意图可能已经不在[超时待办统计](iot-rule-wait-overdue.md)中。

## 4. 严重级别与响应时限

平台值班 5 分钟内确认，目标 30 分钟内缓解。

## 5. 排查步骤

1. 按时间窗和副本定位新增阻断。用受控追踪或授权查询核实租户、规则版本、原执行和等待代次。禁止将业务键、租户或设备标识加入指标。
2. 在租户只读事务中核对 `rule_wait` 的 `status`、`reason`、`generation`、`fire_at` 及已保存的登记或通知编号，按 `wait_id` 和代次核对 `rule_timer_intent` 的登记、核查与取消结果。
3. 请 scheduler 值班核对权威记录、保留清理、登记回包、分片租约、TIMERS 发布确认及死信。核实两端 UTC 时刻和主库时间线，查明从计划到期到首次成功查单间的中断时长。

```promql
sum by (instance) (iot_rule_catalog_blocked_total{reason="TIMER_PROOF_EXPIRED"})
```

## 6. 处置

- 保留当前代次的阻断状态和原始证据，恢复查单依赖、订阅和审计读取。相邻未到截止的等待继续走原有主动核查路径。
- 对原始 `owner,tenant_id,kind,key` 逐项匹配代次、UTC 微秒计划时刻和载荷摘要。仅同一意图的权威 `FIRED`、非空 `fire_id` 且已到期才能作为到期证明。另查撤销、版本交接、重复处理、动作期限与当前授权。
- 已阻断的记录进入受控恢复评审。不能证明已到期时保持阻断。禁止直接更新等待或租约、提高代次重登、以本地时间推进动作、向 TIMERS 补造消息或重跑已交付分支。

## 7. 升级路径

立即通知 rule 和 scheduler 负责人。涉及托管告警时同步 alarm 值班。15 分钟内无法核实来源或怀疑历史回退，升级至平台与存储负责人。

## 8. 事后

单独核销每个阻断项，记录保持隔离或批准恢复的依据。验证同代只结算一次，旧代提示没有执行、过期后继没有重发。观察至少 30 分钟，复核正常等待时延和新增阻断。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [等待与延期](../../../design/rule.md#66-持续时间等待和延期) · [一次性登记补偿](../../../design/p3-scheduler.md#72-业务去重漏发检测和补偿) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
