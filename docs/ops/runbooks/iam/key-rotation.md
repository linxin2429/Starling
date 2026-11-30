# 运维手册：iam 密钥轮换

| 项目 | 内容 |
|---|---|
| 适用场景 | 计划内轮换或密钥疑似泄露后的紧急轮换：用户访问令牌签名密钥、内部主体令牌密钥、refresh MAC 密钥、分页令牌密钥、其他 HMAC 密钥、KEK / DEK |
| 所属服务 | `services/iam`；内部主体令牌涉及全部签发方与校验方 |
| 执行人 | 平台运维；内部主体令牌轮换需各签发方服务负责人配合 |
| 所需权限 | iam 及相关服务的配置与 secret；`iotctl`；KMS 管理权限（KEK）；`iam_platform` 口令（只在 DEK 重新包装时使用） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 通用规则

- **kid 一律小写**：iam 的密钥配置以 kid 为 map 键（`jwt.keys.<kid>`、`principal_token.keys.<kid>`、`refresh.keys.<kid>`），经 `IOT_IAM_..._FILE` 环境变量注入时键名会被转为小写，大写或含 `-` 的 kid 会与 `jwt.active` / `refresh.active` 对不上。新密钥用 `iotctl jwt keypair --dir <目录> --kid <kid>` 生成（kid 须匹配 `^[a-z0-9]{1,32}$`，生成 `<kid>.key`（PKCS#8 私钥，0600）与 `<kid>.pub`（PKIX 公钥）；文件已存在时报错，`--force` 覆盖）。iotctl 只写文件，不保存也不使用私钥。
- `iotctl jwt rotate / activate / retire` 管理的是带清单与 `jwks.json` 的密钥目录，kid 为 RFC 7638 指纹（大小写混合），不能直接作为 iam 的配置键；iam 的用户令牌密钥按下文第 2 节的同一流程（生成 → 发布到 JWKS → 切换 active → 15 分钟后退役）手动完成。
- 每一步都是一次配置变更加滚动重启；**先发布能验证新密钥的配置，再切换签发**，回滚时新旧两版都保留。
- 私钥与 HMAC 密钥只经 secret 文件注入，不写进配置文件、不进日志与工单正文。

## 2. 用户访问令牌签名密钥（`jwt.*`）

```mermaid
sequenceDiagram
  autonumber
  participant O as 运维
  participant I as iam
  participant G as apigw（JWKS 校验方）
  O->>O: iotctl jwt keypair --kid 新 kid
  O->>I: jwt.keys 增加新 kid，active 不变，滚动重启
  I-->>G: JWKS 同时含新旧公钥
  O->>O: 等待校验方刷新 JWKS（≥ 10 分钟）
  O->>I: jwt.active 切到新 kid，滚动重启
  O->>O: 等待旧令牌过期（≥ 15 分钟）
  O->>I: 从 jwt.keys 删除旧 kid，滚动重启，销毁旧私钥
```

1. 生成：`iotctl jwt keypair --dir <密钥目录> --kid iamprod2`。
2. 发布：在 iam 配置中增加 `jwt.keys.iamprod2.private_key`（`IOT_IAM_JWT__KEYS__IAMPROD2__PRIVATE_KEY_FILE`），`jwt.active` 保持旧 kid，滚动重启。确认 `GET /.well-known/jwks.json` 同时含两个 kid。
3. 等待：iam 的 JWKS 响应缓存 5 分钟，apigw 的远程 JWKS 默认每 10 分钟刷新（遇到未知 kid 时最快 30 秒补拉一次），至少等待 10 分钟。
4. 切换：`jwt.active: iamprod2`，滚动重启。滚动期间新旧实例分别用两把密钥签发，两把都在 JWKS 中，均可验证。
5. 退役：切换完成 15 分钟（访问令牌有效期）加 30 秒（leeway）后，从 `jwt.keys` 删除旧 kid，滚动重启，销毁旧私钥文件。
6. 紧急轮换（私钥泄露）：步骤 2～4 可以合并为一次发布，并立即执行步骤 5。旧密钥签发的访问令牌随即失效，客户端用 refresh token 换取新令牌（refresh 不依赖签名密钥），用户无需重新登录。

## 3. 内部主体令牌密钥（`principal_token.keys.*`）

每个签发方（apigw、product、device、pki、data 等）各有一把密钥，kid 与「服务名 + 允许的主体类型」绑定（ADR-0027）。iam 与 iotctl 只持有公钥。

```mermaid
sequenceDiagram
  autonumber
  participant O as 运维
  participant V as 全部校验方（含 iam）
  participant S as 签发方（如 apigw）
  O->>O: iotctl jwt keypair --kid 新 kid
  O->>V: 登记新 kid 公钥与策略，滚动重启
  O->>S: 签发方切换到新 kid，滚动重启
  O->>O: 等待 ≥ 60 秒（令牌寿命 + leeway）
  O->>V: 删除旧 kid，滚动重启
  O->>S: 销毁旧私钥
```

1. 生成：`iotctl jwt keypair --dir <密钥目录> --kid apigwprod2`；私钥交给签发方，公钥分发给全部校验方。
2. 先发布到全部校验方：在 iam 配置中增加

   ```yaml
   principal_token:
     keys:
       apigwprod2:
         service: apigw
         principal_types: [user, app, service]   # 业务服务只填 [service]
   ```

   公钥经 `IOT_IAM_PRINCIPAL_TOKEN__KEYS__APIGWPROD2__PUBLIC_KEY_FILE` 注入；其他校验方同样登记。全部滚动重启后再进入下一步。**顺序不能反**：签发方先切换会让尚未登记新 kid 的校验方拒绝全部请求。
3. 切换签发方的签名 kid，滚动重启签发方。
4. 宽限 60 秒（内部令牌寿命 1 分钟、leeway 5 秒）后，从全部校验方删除旧 kid 并滚动重启；销毁旧私钥。
5. 新增签发方（新服务需要服务身份）走同样的顺序：先在 iam 与各校验方登记公钥与策略、在 `internal.callers` 登记调用权限，再启用签发（设计 §18）。

## 4. refresh MAC 密钥（`refresh.*`）

1. 增加 `refresh.keys.refreshprod2.key`（≥ 32 字符，`IOT_IAM_REFRESH__KEYS__REFRESHPROD2__KEY_FILE`），`refresh.active` 保持旧 kid，滚动重启。
2. `refresh.active: refreshprod2`，滚动重启。新令牌使用新 kid，旧令牌仍可刷新（刷新后换成新 kid）。分两步是为了让滚动期间的每个实例都认识新 kid。
3. 旧 kid 保留到会话绝对超时之后（最长 30 天；平台租户 ≤ 8 小时）再删除。提前删除会让持有旧 kid 令牌的会话刷新失败（`REFRESH_TOKEN_INVALID`），用户需要重新登录。

## 5. 分页令牌密钥（`pagination.*`）

1. 新密钥写入 `pagination.key`，原密钥移到 `pagination.previous_key`（只验签），滚动重启。
2. 分页令牌没有有效期，`previous_key` 至少保留一个发布周期（建议 24 小时）后删除；之后用旧密钥签名的 `page_token` 被拒为 `INVALID_ARGUMENT`，客户端从第一页重新查询。
3. 滚动期间尚未重启的实例不认识新密钥，可能偶发拒绝新签发的 `page_token`，影响与第 2 条相同。

## 6. 其他 HMAC 密钥

`captcha.key`、`pii.hmac_key`、`login.key_hash_key`、`pagination.key` 必须互不相同（一钥一用，配置校验强制）。

| 密钥 | 轮换影响 |
|---|---|
| `captcha.key` | 已发出的验证码（2 分钟有效）全部失效，用户重新获取 |
| `login.key_hash_key` | Valkey 中按旧哈希存的失败计数、锁标记与限流状态全部不可达，相当于清零；库内 `locked_until` 仍然生效。不要在攻击期间轮换 |
| `pii.hmac_key` | 需要重建 PII 盲索引（P4 工具），P1 不轮换；疑似泄露时升级到服务负责人 |

## 7. KEK 与 DEK

```mermaid
sequenceDiagram
  autonumber
  participant O as 运维
  participant C as iotctl
  participant K as KMS
  participant I as iam
  O->>C: iotctl kek rotate
  C->>K: 生成新版本并设为当前版本（旧版本保留用于解密）
  O->>I: local：更新密钥环与主版本后滚动重启
  O->>I: iam dek rewrap
  I->>K: 重新包装 KEK 版本落后的 DEK，删除孤儿 DEK
  O->>C: 全部服务完成后 iotctl kek retire（local）
```

1. `iotctl kek rotate`（local 需 `--dir`；Transit 执行密钥 `rotate`）。
2. local 提供方：把新的 `kek.keys` 与主版本注入 iam（`IOT_IAM_KMS__LOCAL__KEYS_FILE` 与 `kms.local.primary`），滚动重启。Transit 不需要重启。
3. 重新包装 iam 的 DEK。这是平台任务，需要平台连接 `db_platform`（账号 `iam_platform`，`BYPASSRLS`）。平台连接只为这一次运行注入：DSN 与口令文件经 `IOT_IAM_DB_PLATFORM__DSN`、`IOT_IAM_DB_PLATFORM__PASSWORD_FILE` 传入，不写进 `iam serve` 共用的配置文件，也不注入常驻的 `iam serve`，避免对外服务持有跨租户连接：

   ```bash
   IOT_IAM_DB_PLATFORM__DSN='postgres://iam_platform@<pg>:5432/iot_iam?sslmode=require' \
   IOT_IAM_DB_PLATFORM__PASSWORD_FILE=/run/secrets/pg_platform_password \
     iam dek rewrap -c /etc/iot/iam.yaml [--batch-size 500]
   ```

   本地 compose 用 tools profile 的一次性服务 `iam-dek-rewrap`，只有它挂载 `pg_platform_password`：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo \
     run --rm --no-deps iam-dek-rewrap
   # 指定批大小时写出完整子命令
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo \
     run --rm --no-deps iam-dek-rewrap dek rewrap --batch-size 500
   ```

   未注入平台连接时命令报「dek rewrap 是平台任务，须配置 db_platform」退出。执行时先删除租户不存在且创建超过 1 小时的孤儿 DEK，再重新包装 KEK 版本落后的 DEK。输出 `已删除孤儿 DEK N 个，已重新包装 DEK M 个（KEK 版本 V）`；失败时输出已完成的部分并以非零退出，可直接重跑。每次执行在平台租户写一条审计（`iam.iot/TenantDataKey`，动作 `rewrapped`，经 outbox 由运行中的 `iam serve` 发布）。孤儿 DEK 删除数只由这个一次性进程递增，`iam serve` 暴露的同名计数器一直为 0，以输出与审计为准。
4. 全部服务都完成重新包装后，local 提供方才能 `iotctl kek retire --version <旧版本>`（无法自动检查服务库中的 DEK 时须人工确认后加 `--yes`）；Transit 由 `min_decryption_version` 管理。旧版本仍包裹着 DEK 时退役会导致数据永久无法解密。
5. 字段级重新加密（用新 DEK 重新加密数据）在 P4 提供（L-25）。

## 8. 本地环境

本地密钥由 `make env` 调用 `iotctl jwt keypair` 在 `deploy/compose/data/secrets/keys/` 下生成（已存在时跳过）：iam 用户令牌密钥 `iamdev1`，内部令牌密钥 `apigwdev1`、`productdev1`、`devicedev1`、`pkidev1`、`datadev1`；`configs/iam.yaml` 与 `deploy/compose/docker-compose.yaml` 中的 kid 与之一致。本地演练轮换时，同时修改这两个文件中的 kid 与 secret 映射。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §11（配置）、§14（密钥与轮换）、§18（发布与回滚）
- [ADR-0027 内部主体令牌密钥](../../../adr/0027-internal-principal-token-keys.md)
- [iotctl 运维手册](../../iotctl.md)（KEK、JWT 密钥命令）
