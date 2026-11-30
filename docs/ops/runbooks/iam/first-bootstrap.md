# 运维手册：iam 首次引导

| 项目 | 内容 |
|---|---|
| 适用场景 | 新环境首次部署 iam：创建 NATS 资源、建表、创建平台租户与超级管理员、启动服务 |
| 所属服务 | `services/iam` |
| 执行人 | 部署负责人；超级管理员首次改密由被指定的平台超级管理员本人完成 |
| 所需权限 | NATS `iotctl` 账号；iam 的部署配置与 secret；平台租户登录白名单内的网络位置 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写；本地由 `make up` 自动执行同一顺序） |

## 1. 发布顺序

```mermaid
sequenceDiagram
  autonumber
  participant O as 运维
  participant C as iotctl
  participant N as NATS JetStream
  participant M as iam migrate
  participant B as iam bootstrap
  participant S as iam serve
  O->>C: iotctl nats init
  C->>N: 幂等创建 DOMAIN / AUDIT / DLQ 与 iot_leader bucket
  O->>M: iam migrate up（迁移账号）
  M->>M: 建表后执行一次分区维护
  O->>B: iam bootstrap --admin-password-file … --platform-login-cidrs …
  B->>B: 平台租户不存在时创建平台租户与超级管理员
  O->>S: iam serve
  S->>N: VerifyStreams 校验三个 stream
  S-->>O: /readyz 就绪
  O->>S: 超级管理员首次登录并修改口令
```

顺序不能颠倒：`iam serve` 启动时校验 DOMAIN、AUDIT、DLQ 三个 stream，缺少或参数不一致即退出；bootstrap 依赖已迁移的表。各步骤都可重复执行：`nats init` 与 `migrate up` 幂等，bootstrap 在平台租户已存在时不做任何修改并以 0 退出。

## 2. 前提

| 项 | 要求 |
|---|---|
| PostgreSQL | 库 `iot_iam` 与账号 `iam_migrator`（owner）、`iam_app`、`iam_platform`、`iam_ro` 已创建（本地由 `deploy/postgres/initdb/10-iot-databases.sh` 完成） |
| Valkey | ACL 用户 `iam`，key 范围 `~iot:iam:* ~iot:rl:iam:*` |
| NATS | 用户 `iam` 按 [NATS 规范](../../../standards/messaging-nats.md) §13 授权；`iotctl` 用户可创建 stream 与 KV bucket |
| 用户令牌签名密钥 | `iotctl jwt keypair --dir <密钥目录> --kid <kid>` 生成；kid 只能是 1～32 位小写字母数字（配置键经环境变量注入时会被转为小写）。私钥经 `IOT_IAM_JWT__KEYS__<KID>__PRIVATE_KEY_FILE` 注入，`jwt.active` 设为该 kid |
| 内部令牌公钥 | 每个签发方（apigw、product、device、pki、data 等）各一对密钥，由 `iotctl jwt keypair` 生成后私钥交给签发方；iam 只配置公钥与策略 `principal_token.keys.<kid>.{public_key, service, principal_types}`（apigw 为 `[user, app, service]`，其余为 `[service]`） |
| 其他密钥 | `refresh.keys.<kid>.key` 与 `refresh.active`；`captcha.key`、`pii.hmac_key`、`login.key_hash_key`、`pagination.key`（各 ≥ 32 字符且互不相同）；KMS（生产为 Transit，`iotctl kek init` 确保密钥存在） |
| 生产配置 | `app.env: prod`：启动时检查默认密钥与口令，`platform.require_login_allowlist` 强制开启 |

## 3. 步骤

1. **创建 NATS 资源**（以 iotctl 配置的 `nats` 段连接，用户 `iotctl`）：

   ```bash
   iotctl -c /etc/iot/iotctl.yaml nats init            # 未指定 --replicas 时 env=prod 取生产副本数，其余为 1
   iotctl -c /etc/iot/iotctl.yaml nats status          # 只校验，不一致时退出码非 0
   ```

   `nats init` 按 `pkg/mq` 的定义创建 DOMAIN、AUDIT、DLQ，只按 `--replicas` 调整副本数，不改 iam 启动时校验的字段；`iot_leader` bucket 已存在时只校验参数。
2. **建表**：

   ```bash
   iam migrate up -c /etc/iot/iam.yaml
   ```

   输出末尾的 `partman audit_log: … future=N` 中 `N` 应 ≥ 2。
3. **创建平台租户与超级管理员**：

   ```bash
   # 口令文件只含一行口令，用后立即删除；生产环境口令须 ≥ 12 字符，不能是弱口令、占位符或开发口令
   iam bootstrap -c /etc/iot/iam.yaml \
     --admin-password-file /run/secrets/iam_bootstrap_password \
     --admin-username admin \
     --platform-login-cidrs 10.10.0.0/24,192.0.2.10
   ```

   | 参数 | 说明 |
   |---|---|
   | `--admin-password-file` | 初始口令文件（创建时必填，≤ 4 KiB，末尾换行会被去掉） |
   | `--admin-username` | 登录名，默认 `admin` |
   | `--admin-display-name` | 显示名，默认「平台超级管理员」 |
   | `--platform-login-cidrs` | 平台租户登录 IP 白名单，逗号分隔的 CIDR 或 IP；生产环境创建时必填 |

   - 白名单不得含前缀长度为 0 的条目（`0.0.0.0/0`、`::/0`）。这只能挡住最明显的误配：多个宽前缀（如 `0.0.0.0/1` 加 `128.0.0.0/1`）仍能覆盖全部地址，必须只填运维跳板机或运维网段。
   - 成功时输出平台租户 ID 与超级管理员登录名；平台租户已存在时输出「平台租户已存在」，不修改任何数据（白名单、口令都不会被重置）。
   - `platform_super_admin` 只能由 bootstrap 产生，不能经任何 API 分配。
4. **删除口令文件**：从 secret 存储中删除或轮空 `--admin-password-file` 使用的 secret。
5. **启动服务**：`iam serve`，等待 `/readyz`（管理端口，默认 `:9090`）返回 200；`/.well-known/jwks.json`（HTTP 端口）返回包含 `jwt.active` 的公钥。

   ```bash
   iam probe --url http://127.0.0.1:9090/readyz
   ```

6. **超级管理员首次登录并改密**：bootstrap 创建的账号必须在首次登录时修改口令。平台租户的验证码策略固定为 `ALWAYS`，`Login` 与 `ChangeExpiredPassword` 每次调用都要带验证码，且每个验证码只能用一次（校验口令之前先校验验证码，校验后即作废，调用随后失败也不能再用）。在白名单内的网络位置：
   1. `AuthService.GenerateCaptcha` 取得验证码。
   2. `AuthService.Login`，租户编码 `platform`，返回 `PASSWORD_EXPIRED`。这一步只用来确认账号需要改密，可以跳过。
   3. 再次调用 `AuthService.GenerateCaptcha` 取得新的验证码：上一步 `Login` 已用掉第 1 步的验证码，复用会返回 `CAPTCHA_INVALID`。
   4. `AuthService.ChangeExpiredPassword`，提交原口令、新口令与第 3 步的验证码，完成改密并取得令牌。新口令须满足平台租户口令策略（默认最小长度 12、字符类别 ≥ 3、不在弱口令表中）。
   5. 改密成功会触发 [IotIamPlatformAdminLogin](iot-iam-platform-admin-login.md) 告警，安全值班据本次引导记录确认。

## 4. 本地环境

`make up` 按同一顺序执行：`nats-init`（iotctl 镜像，`nats init`）→ `iam-migrate`（`migrate up`）→ `iam-bootstrap`（`bootstrap --admin-password-file /run/secrets/iam_bootstrap_password`，口令来自 `.env` 的 `IOT_IAM_BOOTSTRAP_PASSWORD`）→ `iam`。本地 `configs/iam.yaml` 设 `platform.require_login_allowlist: false`，不要求白名单。演示租户与用户由 `make seed`（`iam seed demo`）创建，生产环境拒绝执行 seed。

## 5. 验证

| 检查 | 期望 |
|---|---|
| `iotctl nats status` | 退出码 0 |
| `iam probe --url http://<iam>:9090/readyz` | 退出码 0 |
| `GET /.well-known/jwks.json` | 含 `jwt.active` 对应的 kid |
| 平台租户审计 | 有 bootstrap 写入的租户与用户创建记录（经 outbox 由 `iam serve` 发布后落库） |
| 超级管理员 | 已完成首次改密，可用新口令登录 |

## 6. 失败处理

| 现象 | 处理 |
|---|---|
| `iam serve` 启动报 stream 不存在或参数不一致 | 重新执行 `iotctl nats init`；参数不一致时先确认是否有人手工改过 stream，按 `nats status` 的输出处置 |
| bootstrap 报「需要 --platform-login-cidrs」 | 生产环境必须提供白名单 |
| bootstrap 报口令检查失败 | 更换满足生产口令要求的初始口令 |
| 登录返回 `LOGIN_IP_DENIED` | 当前位置不在白名单内；白名单写错时按 [平台租户白名单恢复](platform-allowlist-recovery.md) 处理 |
| 登录返回 `UNAVAILABLE` | Valkey 不可用时平台租户登录 fail closed，先恢复 Valkey（[IotIamValkeyFallback](iot-iam-valkey-fallback.md)） |
| 回滚 | 回滚应用版本，不执行 down 迁移；已创建的平台租户保留 |

## 7. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §4（运维子命令）、§14（补偿控制）、§18（发布与回滚）
- [iotctl 运维手册](../../iotctl.md)、[本地环境](../../local-environment.md)
- 相关运维：[break-glass 解锁](break-glass-unlock.md)、[密钥轮换](key-rotation.md)
