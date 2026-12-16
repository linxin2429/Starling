# 0085 交付隔离 outbox 事件的运维重投入口

| 项目 | 内容 |
|---|---|
| 编号 | 0085 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [P0 交接 L-22](0021-p0-completion-handoff.md)、[MQ-42](standards/messaging-nats.md)、[0080](0080-iotctl-pg-init.md) |

## 一、计划

### 1.1 背景与目标

让受权值班人员能够在修复故障后检查和恢复已隔离的 outbox 事件，保留原始消息身份。

### 1.2 范围

交付 iotctl outbox requeue、P1 已有 outbox 服务的最小权限连接配置、运维说明和真实数据库验证。仅恢复已隔离且未发布的记录。DLQ 重放及业务事件内容修改不在范围内。

### 1.3 方案要点

- 仅接受 `iam`、`product`、`device`、`pki`。独立的 `outbox.dsn` 指定对应库与 `<服务>_app` 角色，口令仅经 `IOT_IOTCTL_OUTBOX__PASSWORD_FILE` 传入。连接后在同一事务复核实际库和账号权限。
- `mq_outbox` 属 PG-21 例外，不启用 RLS。必须明确指定单租户或仅平台事件，按一个或多个 `--id` 或显式 `--all` 选择。默认只读预览，执行需 `--execute` 与操作人。一次至多 1000 条，超限整体拒绝，避免无界锁定与输出。
- 执行事务中按 ID 顺序锁定待恢复记录。仅用该事务捕获的非空 ID 集合调用 `pkg/mq/outbox.Requeue`。零匹配安全返回，数量异常则回滚，不访问或输出消息体、消息头、失败原因和秘密。输出 UTC 时间、操作人、目标与数量，供作业系统留档。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iotctl、已有 outbox 服务 |
| API / proto | 无北向接口变化 |
| 数据库 / 迁移 | 只恢复被选记录的重试状态 |
| 事件契约 | 保留 mid、原始内容和消费端幂等 |
| 配置 / 部署 | 专用命令配置、故障恢复说明 |

### 1.5 风险与回滚

先修复根因并预览。执行时重新选取当前匹配的记录，需固定候选范围时逐个指定 ID。事务内失败则回滚，提交阶段断连须核对实际状态。代码可回退命令版本；已重新发布的事件不能撤回，依赖原始 mid 与既有消费者幂等。

### 1.6 验证方式

输入验证、重复执行、空选择、已发布与正常待发记录不受影响。testcontainers 实测凭据隔离、批量和按 ID 恢复，确认事件身份、敏感日志与并发语义。以真实 NATS 观察 relay 保持原 mid。执行 `go test -race -tags integration`、`make cover-diff` 和 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0085-iotctl-outbox-requeue.md` | 计划、验证结果与值班交接 |
| 新增 | `apps/iotctl/internal/cli/{outbox.go,outbox_test.go,outbox_integration_test.go}` | 命令、受限元数据输出、输入校验和真实服务验证 |
| 新增 | `apps/iotctl/internal/outboxops/{config.go,config_test.go,requeue.go,requeue_test.go}` | 选择范围、账号权限复核、锁定与恢复、事务边界测试 |
| 新增 | `apps/iotctl/internal/pgconn/{url.go,url_test.go}` | 共用 PostgreSQL URL 和 TLS 参数白名单 |
| 修改 | `apps/iotctl/internal/cli/{root.go,pg.go}`、`apps/iotctl/internal/pginit/config.go` | 注册命令，统一配置快照、凭据来源和 URL 校验 |
| 修改 | `apps/iotctl/internal/config/config.go`、`configs/iotctl/dev.yaml` | 增加独立 outbox 配置及无口令示例 |
| 修改 | `apps/iotctl/go.mod` | 已锁定的 `github.com/google/uuid v1.6.0` 用于对接 `idgen` 与 `outbox.Requeue`，`google.golang.org/protobuf v1.36.12` 用于验证真实事件。两者均从间接提升为直接依赖，均为 BSD-3-Clause，未引入新模块或版本 |
| 修改 | `docs/ops/iotctl.md` | 配置、操作范围、预览、执行、核验和异常处置 |
| 修改 | `docs/ops/runbooks/iam/iot-iam-outbox-quarantined.md`、`docs/ops/runbooks/product/iot-product-outbox-quarantined.md`、`docs/ops/runbooks/device/iot-device-outbox-quarantined.md`、`docs/ops/runbooks/pki/iot-pki-outbox-quarantined.md` | 限租户只读排查和按 ID 受控恢复，移除手写更新和删除建议 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 复用 `pg init` 的 URL 白名单和 Secret 来源校验，避免两条命令判定同一地址或同名明文变量的规则分叉。
- 联调时 pgx 的 `exec` 模式未能编码已有的 UUID 数组参数。改用 `describe_exec` 在显式事务内识别参数类型，避免依赖跨事务的命名预备语句。未改共享库、表结构或消息契约。

### 2.3 验证结果

- `make tidy`、在 `apps/iotctl` 下执行 `golangci-lint run ./...` 和 `go test -race -count=1 -shuffle=on -covermode=atomic -coverprofile=../../.cache/cover/apps_iotctl.out ./...` 通过。单测验证空 ID、错库和角色、混合凭据、只读事务、仅锁定记录参与更新、提交错误不自动重试。`make cover-diff COVER_IT_DIR="$PWD/tmp/no-int-profile"` 仅计单测为 84.70%（227/268）。
- 在 `apps/iotctl` 执行 `go test -race -count=1 -shuffle=on -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/apps_iotctl.out ./...` 通过。`make cover-diff` 合并后为 100.00%（268/268）。使用独立 `postgres:17.11` 容器，经 `pg init`、迁移角色建表与 `device_app` 实测按 ID 与范围恢复，区分固定平台租户和空租户。验证普通待发、已发布和其他租户不受影响，重复与并发只恢复一次，超过 1000 条整批拒绝，部分更新回滚，权限漂移拒绝，服务端异常不泄漏内容，提交后输出故障可核对。
- 使用独立 `nats:2.15.2` JetStream 容器，在缺少 DOMAIN stream 时让真实 relay 隔离事件。补建后通过 CLI 放回并检查 PubAck 落库，JetStream 仅收到一条，`ce-id`、`Nats-Msg-Id` 均为原 mid，租户与 protobuf 载荷未变。再次执行命中数为零。
- 在 `apps/iotctl` 下执行 `GOWORK=off CGO_ENABLED=0 go build -trimpath -o ../../tmp/iotctl ./cmd/iotctl`。用构建产物核对 `outbox requeue --help` 和 `configs/iotctl/dev.yaml`，空 `--id=` 和缺操作人的 `--execute` 都返回非零且标准输出为空。
- 另以 `GOOS=linux GOARCH=arm64 GOWORK=off CGO_ENABLED=0 go build` 交叉编译通过。使用仓库临时目录的 `go test -overlay` 测试夹具，在隔离 PostgreSQL 中分别为四个服务调用实际 amd64 二进制，验证按角色与库连接、预览、放回、重复执行和错库拒绝。`staging` 和 `prod` 模式均以临时 CA 验证 `verify-full`，受信任连接通过，错误 CA 拒绝。夹具、私钥和二进制已清理。
- `go-licenses check ./cmd/iotctl --disallowed_types=forbidden,restricted --ignore github.com/linxin2429/Starling` 通过。用 0084 的清单脚本重扫七个 Go 入口，`diff -u` 确认全部 110 条许可证记录与原清单一致。
- `make ci` 通过，lint 无问题，Markdown 252 份、Mermaid 305 图、改动记录与 ADR 检查均通过。全仓 `-race` 单测、脚本测试与覆盖率门禁通过，变更行 268/268，gitleaks 未发现泄漏。

- 合入主干后复用 0082 的 `StrictSecrets`，增加预发布和生产的指纹拒绝与脱敏用例，为 0081 的 PKI 手册补充按租户与原 ID 执行的步骤。在 apps/iotctl 内执行 `go test -race -shuffle=on -tags integration -count=1 -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/apps_iotctl.out ./...` 及 `go test -race -tags integration -count=2 -run ^TestOutboxRequeue$ ./internal/cli` 均通过。独立开发全栈对四个服务的空租户与平台租户运行 `iotctl outbox requeue --all` 只读预览，8 次均无写入。合并版 `make ci` 通过，变更行 267/267。

### 2.4 遗留问题与后续事项

- 生产凭据挂载、审批和留档由作业系统负责，`--operator` 是可核对的声明。预览与执行分属两个事务，需冻结范围时列出每个 `--id`。执行超时或输出失败先核对数据库。已发布事件不能撤回。
- 本次只演练隔离容器中的 PostgreSQL 与 JetStream，未验证生产 PgBouncer、TLS 链或告警投递。DLQ 重放、永久无效事件的业务补偿由各自流程处理。
