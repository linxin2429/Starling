# 运维手册：break-glass 解锁

| 项目 | 内容 |
|---|---|
| 适用场景 | 用户被锁定且无法经 API 解锁：租户内没有可用的管理员（例如管理员自己被锁、或被恶意锁定），或平台超级管理员被锁 |
| 所属服务 | `services/iam`（子命令 `iam user unlock`） |
| 执行人 | 平台运维；须两人确认（执行人 + 审批人） |
| 所需权限 | 运行 iam 镜像并使用 iam 部署配置与 secret（数据库、Valkey、KMS） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 何时使用

| 情况 | 首选方式 |
|---|---|
| 租户内有其他可用的管理员 | 管理员调用 `UserService.UnlockUser`（`POST /api/v1/users/{user}:unlock`，权限 `iam:user:unlock`） |
| 平台管理员可代租户操作 | 平台管理员代租户调用 `UnlockUser` |
| 以上都不可用，或平台超级管理员本人被锁 | 本手册的 `iam user unlock` |

锁定会自动到期（锁定时长 1 分钟～4 小时，平台租户 ≥ 30 分钟），可以等待时优先等待。被攻击导致的锁定（见 [IotIamLoginFailureSpike](iot-iam-login-failure-spike.md)、[IotIamPlatformLoginFailures](iot-iam-platform-login-failures.md)）在攻击停止前解锁会再次被锁。

## 2. 步骤

```mermaid
flowchart TD
  A["收到解锁请求"] --> B["核实申请人身份<br/>独立渠道回拨"]
  B --> C["审批人确认"]
  C --> D{"怀疑账号已被盗用"}
  D -->|是| E["iam user unlock --force-logout<br/>随后重置口令"]
  D -->|否| F["iam user unlock"]
  E --> G["确认可登录并记录"]
  F --> G
```

1. **核实身份**：通过独立渠道（登记的电话、工单系统）确认申请人就是该账号的持有人；记录租户编码、登录名、申请人、审批人。
2. **执行解锁**（使用与 `iam serve` 相同的配置；子命令直连数据库与 Valkey，不连 NATS）：

   ```bash
   iam user unlock -c /etc/iot/iam.yaml --tenant <租户编码> --username <登录名>
   # 怀疑会话已被盗用时，同时吊销该用户的全部有效会话
   iam user unlock -c /etc/iot/iam.yaml --tenant <租户编码> --username <登录名> --force-logout
   ```

   本地 compose：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo \
     run --rm --no-deps iam-migrate user unlock --tenant <租户编码> --username <登录名> [--force-logout]
   ```

3. **解读输出**：

   | 输出 | 含义 |
   |---|---|
   | `已强制下线 N 个会话` | 只在 `--force-logout` 时出现 |
   | `已解锁用户 <登录名>（<用户 ID>，租户 <编码>）` | 库内锁定与失败计数已清零，Valkey 中的锁标记（`lk`）与失败计数（`lf`）已删除 |
   | `库内已解锁，Valkey 锁标记将在 TTL 到期后消失……`，随后报错退出 | Valkey 不可用：库内已解锁，但锁标记仍在，用户在锁标记 TTL 内仍会收到 `ACCOUNT_LOCKED`。Valkey 恢复后重新执行本命令 |

   租户编码或登录名不存在时命令报错退出，不做任何修改。
4. **事件与审计**：解锁与强制下线都写审计（经 `mq_outbox`，由运行中的 `iam serve` 发布）；`--force-logout` 产生的会话吊销同样经 outbox 传播到 apigw。iam serve 未运行时这些事件在其启动后补发。
5. **确认**：请用户登录；`--force-logout` 或怀疑被盗用时，由租户管理员（或平台管理员代租户）立即执行 `ResetUserPassword`，平台超级管理员则在登录后自行修改口令。

## 3. 注意

- 只清库不清 Valkey 会让用户在锁标记 TTL 内仍被拒，因此 Valkey 不可用时命令以失败退出，提示稍后重试。
- 不要直接修改数据库中的 `locked_until` 或手工删除 Valkey 键：绕过了审计，也容易漏掉其中一处。
- 每次执行都要在值班记录中写明租户、登录名、申请人、审批人、执行时间与是否强制下线；平台租户的解锁纳入每周 [padm 操作复核](platform-admin-review.md)。

## 4. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.1（登录与锁定）、§8.5（Valkey key：解锁）、§14（STRIDE D）
- 相关运维：[首次引导](first-bootstrap.md)、[平台租户白名单恢复](platform-allowlist-recovery.md)
