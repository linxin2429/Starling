# 运维手册：apigw 状态表恢复

| 项目 | 内容 |
|---|---|
| 适用场景 | 自动处置失败或数据被伪造时，手工恢复 apigw 在 Valkey 中的安全状态：吊销表纪元、单个用户的 uv 下限、租户封禁哈希 |
| 所属服务 | `services/apigw` |
| 执行人 | 平台运维；涉及伪造事件时由安全值班确认 |
| 所需权限 | 运行 `apigw` 子命令（与 `apigw serve` 相同的配置与 secret）；Valkey ACL 用户 `apigw` |
| 最后验证 | 2026-12-05（0044：本地全栈执行 `reset-epoch` 与删除整个封禁哈希，均按下文的预期恢复） |

## 1. 状态与恢复手段

| 状态 | Valkey key | 自动处置 | 手工恢复 |
|---|---|---|---|
| 吊销表纪元（同时是 AK/SK nonce 表的恢复纪元） | `iot:apigw:{rev}:epoch` | 缺失时请求以 `SET NX` 初始化；durable 新建或有缺口、吊销消息转入 DLQ 时覆盖 | 第 2 节 `apigw revocation reset-epoch` |
| 会话吊销 | `iot:apigw:{rev}:sid:<tenant32>:<sid32>` | 20 分钟后过期 | 不需要（伪造的会话吊销只会让会话下线，用户重新登录即可） |
| 用户 uv 下限 | `iot:apigw:{rev}:uv:<tenant32>:<user32>` | 20 分钟后过期 | 第 3 节删除单个用户的 uv 键 |
| 租户封禁哈希 | `iot:apigw:tenant:states` | `_synced` 缺失时全量重建；DLQ、版本跳变、周期对账在已同步的表上重建 | 第 4 节删除整个哈希 |

durable 将新建，或 DOMAIN 中被删除消息的时间可能晚于派生状态的覆盖时刻，都会触发缺口处置。吊销表覆盖到当前时间减去 `revocation.entry_ttl` 再减 1 分钟。租户表覆盖到 `_synced` 减 1 小时，字段缺失时没有可依赖的水位。无法读取水位时暂停拉取并重试。按 subject 清除或单条删除不一定改变流的保留边界，须按 [JetStream 变更步骤](../mq/README.md#变更与回滚)手动恢复。

`<tenant32>`、`<user32>` 是 UUID 去掉连字符后的 32 位小写十六进制（例如 `019a2d08-f644-7b1a-a039-20df7bae86a1` 写作 `019a2d08f6447b1aa03920df7bae86a1`）；`{rev}` 是 hash tag 的字面量，不是占位符。

本地命令前缀（下文以 `$C` 表示）：

```bash
C="docker compose --project-directory deploy/compose --env-file deploy/compose/.env"
# 以 apigw 用户访问 Valkey（只能访问 apigw 自己的前缀）
$C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" <命令>'
```

## 2. 重置吊销表纪元（reset-epoch）

**何时使用**（只在自动处置失败时）：

- 吊销消息转入 DLQ 后，Valkey 恢复之前 apigw 重启过（进程内的「待覆盖纪元」标记丢失，[IotApigwConsumerDLQ](iot-apigw-consumer-dlq.md)）；
- Valkey 内存写满期间吊销写入失败（[IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md)），释放内存之后；
- 回滚跨越纪元结构变更（设计 §17）。

**影响**：之后 20 分钟（`revocation.entry_ttl`）内，`iat` 早于「新纪元 + 2 秒」的用户令牌返回 `TOKEN_REFRESH_REQUIRED`，客户端刷新一次即可，刷新时 iam 判定会话是否已被吊销；10 分钟内时间戳早于新纪元的 AK/SK 请求返回 `SIGNATURE_EXPIRED`，客户端重新签名即可。

**执行**：

```bash
# 生产：与 apigw serve 使用相同的配置与 secret，只连接 Valkey
apigw revocation reset-epoch -c /etc/iot/apigw.yaml

# 本地 compose
$C --profile infra --profile demo run --rm --no-deps apigw revocation reset-epoch
```

**输出**（新纪元只出现在这里）：

```text
吊销表纪元已覆盖为 2026-12-05T15:17:22.88Z（1796483842880）；20m0s 内签发早于纪元的用户令牌须刷新。
```

- 命令以 Valkey `TIME` 覆盖纪元，并在返回前等待 `WAITAOF` 落盘；Valkey 不可写（内存写满、不可用）或 `WAITAOF` 计数不足时报错退出，纪元不变，修复 Valkey 后重新执行。
- `iot_apigw_revocation_epoch_resets_total{reason="manual"}` 只在子命令进程内计数，**不会**出现在 `apigw serve` 的指标中，也不会触发 [IotApigwRevocationEpochReset](iot-apigw-revocation-epoch-reset.md)。把命令输出（新纪元）记录到运维工单，作为执行记录。
- 确认：`GET "iot:apigw:{rev}:epoch"` 的值等于输出中括号里的毫秒数。

## 3. 删除单个用户的 uv 键

**何时使用**：伪造的 `dom.iam.token.revoked` 给某个用户写入了极大的 `min_user_version`（设计 §13 R-7），该用户刷新后得到的新令牌仍低于下限，反复收到 `TOKEN_REFRESH_REQUIRED`。

**执行**：

```bash
# 查看当前下限（十进制）；与 iam 中该用户的真实版本比较
$C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" GET "iot:apigw:{rev}:uv:<tenant32>:<user32>"'
# 删除
$C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" DEL "iot:apigw:{rev}:uv:<tenant32>:<user32>"'
```

- 删除后，该用户的令牌只按会话吊销与纪元判定。如果最近 20 分钟内 iam 也给这个用户写过真实的 uv（改角色、改密等），删除会让这次真实 bump 之前签发的令牌在过期前（≤ 15 分钟）不再被要求刷新；需要立即生效时，在 iam 对该用户执行强制下线，重新产生吊销事件。
- 不删除也会在 20 分钟后自动过期；伪造事件的来源按 [IotApigwTenantStateVersionJump](iot-apigw-tenant-state-version-jump.md) 第 5 节调查。

## 4. 删除整个租户封禁哈希

**何时使用**：

- 怀疑伪造的租户事件在跳变上限内被接受（某租户的版本比 iam 的 revision 大，导致真实的停用或启用被当作旧版本丢弃，R-7）；
- 回滚跨越封禁哈希结构变更（旧格式的条目不可信，设计 §17）。

只删除 `_synced` 不够：全量重建按「取较大者」合并，伪造的大版本条目会保留。必须删除整个哈希，让表经 503 → 全量重建回到 iam 的值。

**影响**：从删除到重建完成，全部已认证请求返回 503（`UNAVAILABLE`，带 `Retry-After: 1`），匿名路由（登录、刷新）不受影响。重建由第一个读到 `_synced` 缺失的请求触发，本地只有几个租户时 1 秒内完成；生产耗时见看板「重建耗时 P99」。

**执行前确认 iam 可用**：重建依赖 iam 的 `ListTenantStates`，iam 不可用时会一直 503。

```bash
# 先记录现状（每个租户的「状态:版本」，1 正常、2 停用），供事后比对
$C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" HGETALL iot:apigw:tenant:states'
# 删除整个哈希
$C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" DEL iot:apigw:tenant:states'
# 确认重建完成：_synced 与 _gen 重新出现，各租户版本等于 iam 的 revision
$C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" HMGET iot:apigw:tenant:states _synced _gen'
```

```promql
sum by (trigger, result) (increase(iot_apigw_tenant_state_rebuilds_total[15m]))
```

重建记为 `trigger="unsynced"`、`result="ok"`。

## 5. 不要做的事

- 不要删除 `iot:apigw:{rev}:*` 下的全部键来「重置吊销」：会丢失仍有效的会话吊销；需要整体兜底时用第 2 节的 `reset-epoch`。
- 不要手工写入封禁条目或纪元的值：版本比较与纪元判定依赖 iam 的版本与 Valkey `TIME`。
- 不要删除或重建 `apigw-dom-token`、`apigw-dom-tenant` durable 作为恢复手段：它会触发缺口处置（覆盖纪元、删除 `_synced`），效果等同于第 2、4 节同时执行，且不留执行记录。

## 6. 相关链接

- [apigw 设计](../../../design/apigw.md) §6.1（纪元状态机）、§6.2（表同步）、§7.1（Valkey key）、§13（R-7）、§17（回滚）
- [ADR-0031](../../../adr/0031-apigw-state-loss-detection-and-recovery.md)
