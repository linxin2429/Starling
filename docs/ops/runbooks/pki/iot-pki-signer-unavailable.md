# Runbook · IotPkiSignerUnavailable

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | warning |
| 路由 | 安全值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki)，各副本签发材料 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```yaml
- alert: IotPkiSignerUnavailable
  expr: iot_pki_signer_ready == 0
  for: 2m
  labels:
    service: pki
    severity: warning
    team: security
  annotations:
    summary: "证书签发材料不可用"
    description: "实例 {{ $labels.instance }} 已连续 2 分钟未通过签发检查，当前可用标志为 {{ $value }}。请核对 KMS 和中间 CA。"
    runbook_url: "docs/ops/runbooks/pki/iot-pki-signer-unavailable.md"
```

## 2. 含义

该副本连续 2 分钟未能读取当前签发链、解封中间 CA 私钥并核对公钥。每个副本启动时立即检查，之后每 30 秒检查，单次时限 5 秒。启动后首次成功前指标为 0，状态变化才写日志。

## 3. 影响

故障副本的签发、代生成和 CRL 出具可能返回 `UNAVAILABLE`。KMS 故障期间，绑定核验、公开证书读取和吊销可继续工作。签发链校验、业务库或 NATS 故障还会使 `/readyz` 返回 503。CRL 出具出现实际错误时同时按 [IotPkiCrlSigningFailures](iot-pki-crl-signing-failures.md) 处置。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。发生签发失败、绑定核验失败时，先检查相应的可用性预算与 critical 告警。

## 5. 排查步骤

1. 在 [iot-pki](http://127.0.0.1:3000/d/iot-pki) 按 `instance` 区分单副本与全体故障。对照 KMS 可用性、服务侧网络策略、DNS 与证书信任链。核对最近的网络和凭据发布记录。查询实例及 RPC 失败分布。

   ```promql
   iot_pki_signer_ready == 0
   ```

   ```promql
   sum by (instance, grpc_method, grpc_code) (
     rate(grpc_server_handled_total{grpc_service=~"iot[.]pki[.]v1[.].*",grpc_code!="OK"}[5m])
   )
   ```

2. 请安全值班在 KMS 核对当前副本身份的解封授权、令牌有效期、密钥名称与最小可解密版本。由 DBA 在 `iot_pki` 仅提取代次、版本和到期时间，与 KMS 及变更记录对照。

   ```sql
   SELECT generation, active, kek_version, expire_time
   FROM pki_ca
   ORDER BY generation DESC;
   ```

3. 核对当前 CA 的指纹、有效期、颁发链和导入批次。密封材料须属于同一代次、同一行 ID。通过受控导入作业验证密钥配对。禁止拉取私钥、完整密封材料或 KMS 令牌到终端或工单。

## 6. 处置

修复网络或还原正确的 KMS 服务身份与版本可用性。仅有个别副本异常时核对新旧配置，按[发布与回滚](README.md#发布与回滚)分批撤销异常变更。密封材料不匹配时停止受影响的签发入口，由证书负责人复核可信来源后按导入流程修复。保持吊销记录和已签署 CRL 编号，避免反复重启所有实例。

## 7. 升级路径

通知证书服务负责人和 KMS 值班组。涉及误签、密钥泄露或无法核对吊销历史时立即升级为安全事件。

## 8. 事后

确认每个副本至少两个周期检查成功，验证受控设备的签发、绑定与 CRL，观察 30 分钟。工单保留实例、时间点、影响的接口和实际处置，不记录凭据。

## 9. 相关链接

[签发链与监控设计](../../../design/pki.md) · [告警规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [值班流程](README.md#响应与升级)
