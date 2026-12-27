# PKI 数据回退后的吊销与 CRL 恢复

| 项目 | 说明 |
|---|---|
| 负责人 | DBA 执行数据恢复和 SQL，证书服务负责人复核吊销与 CRL，接入负责人核对节点状态 |
| 所需权限 | 经授权的数据库恢复账号、跨租户读取 `iot_iam.audit_log` 的审计账号、可更新 `iot_pki` 证书和 CA 的 DBA 账号、必要时只读 DOMAIN 权限 |
| 适用情形 | 数据库已回退或即将回退，或接入侧报告 CRL 编号倒退 |
| 依据 | [PKI 设计第 11.2 节](../../../design/pki.md#112-数据回退后的恢复) |

恢复点之后吊销的证书可能重新通过绑定核验。恢复期间保持 X.509 新连接关闭；已有会话按 connector 的复核策略处理。回退后的数据即使已通过 `/readyz` 也不能直接承载流量。

## 1. 停止服务并确定窗口

先在变更单登记审批人、执行人、故障窗口、备份标识、恢复点、时区、受影响环境和实例。停止 pki 所有副本并冻结自动扩缩容后再恢复 `iot_pki`。若已在回退数据上提供服务，立即停止，追查期间通过核验的连接。保留各签发者已知最高 CRL 编号、节点观测记录和审计证据。

## 2. 汇总吊销记录

以只读审计账号连接 `iot_iam`。在 psql 中输入经确认的带时区恢复点，向前多取 10 分钟，排除平台镜像。按最早发生时间保留每张证书的原始吊销记录。

```sql
\set ON_ERROR_STOP on
\prompt '恢复点（含时区） ' restore_at
SELECT DISTINCT ON (resource_name)
       tenant_id, split_part(resource_name, '/', 2)::uuid AS certificate_id, created_at AS revoked_at
FROM audit_log
WHERE source = 'pki' AND resource_type = 'pki.iot/DeviceCertificate' AND action = 'revoked'
  AND result = 'succeeded' AND source_id IS NULL
  AND created_at >= :'restore_at'::timestamptz - interval '10 minutes'
ORDER BY resource_name, created_at;
```

核实审计消费位置已覆盖回退前最后一条事件。若 iam 也回退或审计不全，由消息平台值班只读提取 DOMAIN 中的 `dom.pki.certificate.revoked`，按 `DomainEvent` 及其 `CertificateRevokedPayload` 解码，核对租户、证书 ID 和吊销时间，按相同三列去重。DOMAIN 保留 7 天，无法证明覆盖完整窗口时继续关闭 X.509 新连接并升级为安全事件。

将结果通过受控数据通道交给 DBA，限制访问并核对行数和校验和。不要在工单附加结果文件。

## 3. 原子恢复并提升编号

在 `iot_pki` 的同一个 psql 会话执行。下列例子用 `\copy` 读取受控工作目录下无表头的三列 CSV。输入文件应由审计账号按上一步查询导出，时间带时区。

```sql
\set ON_ERROR_STOP on
BEGIN;
CREATE TEMPORARY TABLE revoked (
    tenant_id uuid NOT NULL,
    certificate_id uuid NOT NULL,
    revoked_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, certificate_id)
) ON COMMIT DROP;
\copy revoked (tenant_id, certificate_id, revoked_at) FROM 'revoked.csv' WITH (FORMAT csv)

UPDATE device_certificate c
SET revoked_at = r.revoked_at, revision = 2, updated_at = now(), updated_by = 'system:pki'
FROM revoked r
WHERE c.tenant_id = r.tenant_id AND c.id = r.certificate_id AND c.revoked_at IS NULL;

UPDATE pki_ca
SET crl_number = GREATEST(crl_number, extract(epoch FROM now())::bigint), updated_at = now(), updated_by = 'system:pki';

SELECT id, generation, crl_number FROM pki_ca ORDER BY generation;
SELECT count(*) AS unmatched FROM revoked r
WHERE NOT EXISTS (
    SELECT 1 FROM device_certificate c
    WHERE c.tenant_id = r.tenant_id AND c.id = r.certificate_id AND c.revoked_at IS NOT NULL
);
```

比对输入与命中数。未命中的记录仅允许来自恢复点之后签发、当前已不存在的证书。确认每代 `crl_number` 均不低于回退前已知最高编号。若有出入，执行 `ROLLBACK` 并由 DBA 和证书负责人核查恢复点、时钟、数据来源和历史水位。通过后执行 `COMMIT`，记录更新行数、每代新编号与提交时间。重复执行只补写未恢复的记录，编号不会减小。清理受控临时文件。

## 4. 验证和恢复接入

1. 隔离对外流量，启动 pki，从 connector 受控实例按自身服务身份查询，确认吊销样本的绑定返回 `PKI_CERTIFICATE_NOT_FOUND`，未吊销样本正常。检查各副本 `iot_pki_signer_ready == 1`。
2. 对每个有效签发者请求新 CRL，验签并核对编号大于历史水位，条目数与下列查询一致，抽查补写的序列号。任何失败都应继续隔离。

   ```sql
   SELECT ca.id, ca.crl_number, count(c.id) AS revoked
   FROM pki_ca ca
   LEFT JOIN device_certificate c ON c.issuer_id = ca.id AND c.revoked_at IS NOT NULL
   WHERE ca.expire_time > now()
   GROUP BY ca.id, ca.crl_number;
   ```

3. 放开已核实的接入流量并监看 `iot_connector_crl_regressed_issuers`。一个拉取周期后仍未归零时，确认差集全部属于恢复点之后签发且已不存在的证书。逐节点滚动重启 connector，复核绑定和存量会话。差集无法解释时保持隔离并升级安全事件。
4. 按 `issued`、`generated` 审计汇总恢复点后签发、需要重新申请的证书，交由租户负责人处理。直接 SQL 不产生业务审计，工单须包含双人复核、命令版本、影响行数、CRL 编号、验证结果、异常节点和解除隔离时间。
