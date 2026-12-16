# Runbook · IotPkiOutboxQuarantined

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# warning，首次满足即触发
max(iot_mq_outbox_dead_records{svc="pki"}) > 0
```

## 2. 含义

存在已隔离且不会自动重试的记录。

## 3. 影响

吊销通知或审计可能未到达。即使普通待发布数量已清零，隔离记录仍需要单独恢复。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
max by (instance) (iot_mq_outbox_dead_records{svc="pki"})
```

经授权按记录 ID、subject、隔离时间与长度定位失败项，检查消息上限、头部、主题权限和流状态。只展示元数据，禁止转储 payload。

## 6. 处置

修复根因后按 [iotctl 手册第 14 节](../../iotctl.md#14-恢复已隔离的-outbox-事件) 配置 `pki_app` 到 `iot_pki` 的专用连接和口令文件。核对已获授权的租户与原始事件 ID，先执行只读预览。

```bash
iotctl outbox requeue --service pki --tenant-id "$tenant_id" --id "$mid"
```

确认预览仅命中目标行，再按相同范围执行并留存作业记录。已发布、仍在重试或不属于该租户的行不会被重置。

```bash
iotctl outbox requeue --service pki --tenant-id "$tenant_id" --id "$mid" \
  --execute --operator "$operator"
```

重投保留 mid 和原始载荷，发布由 pki 的 relay 完成。禁止复制消息重新发布。涉及吊销的记录同时通知安全值班核查实际证书状态。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由平台值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

确认原记录已获 PubAck，隔离计数归零，审计可以按时间与操作主体核对，指纹已失效。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
