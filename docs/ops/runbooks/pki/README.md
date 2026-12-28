# PKI 值班手册

在 [iot-pki 看板](http://127.0.0.1:3000/d/iot-pki) 确认时间范围，先看在线实例、服务端错误率和绑定核验，再查看证书操作、CRL、outbox 与依赖。默认管理端口为 19095。告警规则见 [pki.rules.yaml](../../../../deploy/observability/prometheus/rules/pki.rules.yaml)，30 天目标见 [Sloth 规格](../../../../deploy/observability/slo/pki.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotPkiInternalCallsDenied](iot-pki-internal-calls-denied.md) | warning | 安全值班 | 内部证书接口出现越权请求 |
| [IotPkiKeyGenerationBurst](iot-pki-key-generation-burst.md) | warning | 安全值班 | 代生成设备私钥的请求量突增 |
| [IotPkiRevocationFailures](iot-pki-revocation-failures.md) | critical | 安全值班 | 设备证书吊销请求出现服务错误 |
| [IotPkiSignerUnavailable](iot-pki-signer-unavailable.md) | warning | 安全值班 | 副本连续 2 分钟签发材料不可用 |
| [IotPkiCrlSigningFailures](iot-pki-crl-signing-failures.md) | critical | 安全值班 | 签发吊销列表失败 |
| [IotPkiIssuerExpiring](iot-pki-issuer-expiring.md) | warning / critical | 安全值班 | 当前中间 CA 的剩余有效期不足 120 天 |
| [IotPkiRootExpiring](iot-pki-root-expiring.md) | warning / critical | 安全值班 | 当前根 CA 的剩余有效期不足 120 天 |
| [IotPkiExpiryCheckStale](iot-pki-expiry-check-stale.md) | warning | 平台值班 | 证书到期巡检未按时返回 |
| [IotPkiCrlCapacityHigh](iot-pki-crl-capacity-high.md) | warning | 平台值班 | 单个中间 CA 的吊销列表超过容量预警线 |
| [IotPkiOutboxLagHigh](iot-pki-outbox-lag-high.md) | warning | 平台值班 | 证书事件发布滞后 |
| [IotPkiOutboxQuarantined](iot-pki-outbox-quarantined.md) | warning | 平台值班 | 证书事件被隔离 |
| [IotPkiApiAvailabilityBudgetBurn](iot-pki-api-availability-budget-burn.md) | critical / warning | 平台值班 | 外部证书接口可用性预算消耗过快 |
| [IotPkiBindingAvailabilityBudgetBurn](iot-pki-binding-availability-budget-burn.md) | critical / warning | 平台值班 | 内部指纹绑定核验可用性预算消耗过快 |

## 响应与升级

- 先核实故障窗口和最近部署，确认 `/healthz`、`/readyz` 与实际 RPC 成功率。只查必要的脱敏字段。按 trace_id 从 apigw 关联到 pki、device、iam，按授权范围核对证书状态和审计。禁止复制私钥、CSR、密封文件、令牌和完整响应到工单。
- 绑定核验、吊销状态或签署能力异常时联系 PKI 与接入负责人。权限或密钥交付异常立即联系安全值班。主库和消息故障同步通知平台值班。预发布与生产使用组织的值班通讯录，本地通过 Alertmanager 和 Mailpit 核对路由。
- critical 在 5 分钟内确认并通知负责人，目标 30 分钟内缓解。warning 在 30 分钟内确认，目标 4 小时内缓解。超时升级到平台负责人。critical 在 5 个工作日内完成复盘，调整阈值时同步更新测试。

## 发布与回滚

- 先停止异常的签发入口，保留必要的查询、核验和吊销能力。撤回有问题的应用版本时保留数据、密钥环、各代中间 CA、吊销历史和已签署 CRL 的编号。迁移只前滚。
- 按[数据回退恢复手册](pki-data-rollback.md)停止服务并恢复数据库。在确认吊销历史完整、CRL 编号单调且新签名可验证之前，保持连接侧拒绝不确定的绑定。禁止以回放授权结果、清空隔离事件、恢复旧授权快照或跳过证书验证作为缓解手段。
- P2 起 `/readyz` 保证绑定核验与吊销的依赖就绪，外部监控判断签发能力请使用 `iot_pki_signer_ready`。
- 巡检默认每 15 分钟执行，读数按 `expiry.pki` 当选实例筛选。调整巡检周期或签发时长时同步复核监控阈值。代生成私钥的 50 次每 5 分钟是 P1 初始告警线，生产前按受控批量申请计划校准。
- 可用性以 30 天为窗口。critical 要求 1h 与 5m 同超 14.4 倍，或 6h 与 30m 同超 6 倍预算。warning 要求 1d 与 2h 同超 3 倍，或 3d 与 6h 同超 1 倍。无请求时不消耗预算。Alertmanager 抑制同服务同名的低级别告警。
