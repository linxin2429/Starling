# TDengine 业务账号初始化

部署 Job 在启动 data writer 和 data api 前执行 `iotctl tdengine accounts`。它核对或补建固定账号 `iot_writer`、`iot_reader`，保留既有口令。仅管理员 Job 持有 root 口令，各业务进程只挂载自己的口令。

本命令与 `tdengine init` 的建库计划独立。`make up-infra` 继续使用本地 Compose 的 `tdengine-init` 脚本，该脚本会同步已有口令，只用于本地开发。

## 1. 部署准备

参照 [TD-52 至 TD-55](../standards/database-tdengine.md) 限制网络访问。仅放行初始化 Job 和 data 进程访问各自的 taosAdapter，使用 WebSocket 端点 `host:port`。禁止把账号、口令、协议或查询参数写入端点。

以下示例采用已由服务网格保护的 taosAdapter 链路。`mesh_mtls: true` 是部署方完成 mTLS 验证的声明，命令本身无法检查网格策略。未启用网格时，可在提供受信任 WSS 端点的部署中设置 `tdengine.tls: true`，删除 `mesh_mtls`。`staging` 和 `prod` 会拒绝两项均未开启的配置。

```yaml
env: prod
tdengine:
  endpoints: ["taosadapter-0:6041", "taosadapter-1:6041"]
  user: root
td_accounts:
  mesh_mtls: true
```

将三份相互独立的口令通过只读 Secret 卷注入。管理口令应与实例已设置的 root 口令一致。业务口令在该命令中只用于首次创建和验证登录。禁止通过命令行、普通环境变量和配置文件传入口令。不要同时设置明文和 `*_FILE` 变量。

```bash
export IOT_IOTCTL_TDENGINE__PASSWORD_FILE=/run/secrets/td-root
export IOT_IOTCTL_TD_ACCOUNTS__WRITER_PASSWORD_FILE=/run/secrets/td-writer
export IOT_IOTCTL_TD_ACCOUNTS__READER_PASSWORD_FILE=/run/secrets/td-reader
export IOT_IOTCTL_DEV_SECRET_SHA256_FILE=/run/secrets/dev-secret.sha256
```

- 业务口令应由密钥管理系统随机生成。命令按仓库使用的 TDengine 3.4.3.9 校验长度为 8 至 255 字节，并要求包含大写、小写、数字、特殊字符中的至少三类。推荐使用至少 24 位的随机字母和数字，同时包含大写、小写和数字。
- 可用的特殊字符为 `!#$%&()*+,-.:<=>?@[]^_{|}~`。命令拒绝引号、反斜线、空白和控制字符。
- `staging` 和 `prod` 同时执行统一的密钥检查，三份口令均至少 16 个字符。随部署挂载[开发材料指纹清单](development-secret-policy.md)，保留历史禁用指纹。

## 2. 执行和核查

```bash
iotctl tdengine accounts --dry-run
iotctl --config /etc/iot/iotctl.yaml tdengine accounts
iotctl --config /etc/iot/iotctl.yaml tdengine accounts --check
```

`--dry-run` 仅列出固定账号和计划，不要求口令，也不连接 TDengine。`--check` 只读，缺失或不符合预期时返回非零。两个选项不能并用，建库用的 `--db`、`--profile` 等参数不适用于账号命令。

初始化先确认两个账号的配置，再检查既有账号的启用状态、非超级用户属性、`SYSINFO 0` 和实际登录。核对通过后逐个补建缺失账号，再使用各自的 Secret 独立登录。并发任务抢先创建账号时也会重新核验。退出码 0 表示两个账号都已通过核验。

**TDengine 3.4.3.9 社区版不支持按库 `GRANT`**。普通账号具备超出业务预期的读写和 DDL 权限。分离凭据用于轮换与身份区分。只读访问还需按 TD-55 在应用代码和 data api 的独立 taosAdapter 上限制，并由 NetworkPolicy 限定 data api 只能访问该实例（TD-54），详见 [ADR-0019](../adr/0019-tdengine-stmt2-verification.md)。

## 3. 故障与回滚

| 现象 | 处理方式 |
|---|---|
| 连接前报配置或指纹错误 | 检查端点、WSS 或网格 mTLS、三个唯一的 Secret 文件和拒绝清单。更换命中的口令，禁止在共享环境切回 dev |
| 已有账号禁用、权限异常或登录失败 | 确认连接到了目标集群，核对账号停用原因和 Secret 版本。命令不会启用账号、改密或变更权限 |
| 首个账号已创建，第二个账号失败 | 保留成功项，修正凭据或实例异常后重试。两个账号分别创建，不提供跨账号回滚 |
| 发布回退 | 恢复上一版本 Job 与对应 Secret，执行 `--check` 复核。禁止通过删账号或清库回退 |

命令只输出固定账号、执行状态或故障原因。排查时保留退出码和脱敏错误，避免采集 SQL 原文、命令环境或 Secret 内容。
