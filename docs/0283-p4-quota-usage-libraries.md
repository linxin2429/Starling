# 0283 P4 QT-2 共享配额计数、用量读取与限额缓存

| 项目 | 内容 |
|---|---|
| 编号 | 0283 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [QT-2](design/p4-quota.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

复用已有计数逻辑，给控制面和高频路径提供一致的限额读取能力。

### 1.2 范围

- 做：`pkg/quota`（含 scheduler 计数器移出）、`pkg/usage`、`iamclient.QuotaCache`。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 QT-2 为准。沿用现有模块依赖方向，以独立测试核对成功、失败与边界行为。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | scheduler、iam 调用方、data |
| API / proto | 不改变已有 RPC |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 租户变化触发缓存失效 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

并发更新和缓存过期可能误限流，验证旧值与冷启动行为。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

单元覆盖率 ≥ 80%，scheduler 原有测试不改断言全部通过。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0283-p4-quota-usage-libraries.md` | QT-2 计划与验证记录 |
| 新增 | `pkg/quota/{keys,keys_test,estimate,estimate_test}.go` | 校验 17 个配额键、通用上限和单网关上限。按账号合并在途计数，保留事务提交和回滚语义，限额按次传入。调高限额后若原查询被截断且可能有余量，则先复核实际行数 |
| 新增 | `pkg/usage/{usage,usage_test,reader,reader_test,reader_integration_test}.go` | 构造连接与 UTC 日累计键，严格编解码各写者的绝对值。每页只读至多 100 个租户，按 Valkey 时钟过滤过期连接，单独支持日结算。损坏、溢出与读失败均使整页失败 |
| 新增 | `pkg/iamclient/{quotas,quota_refresh,quota_broadcast,quotas_test,quota_concurrency_test}.go` | 增加服务身份直读与缓存。Get 合并同租户调用，Peek 在 20 毫秒或 100 个租户时合批。按租户版本过滤重复与乱序广播，回源中收到新版本时保留过期标记。支持版本回退、负缓存、失败退避、结果指标和回源追踪 |
| 修改 | `pkg/iamclient/client.go` | 补充缓存后台组件与广播处理器的装配示例 |
| 修改 | `services/scheduler/internal/biz/{quota,register,cron_control}.go` | 一次性与周期登记共用计数器。保留计数仓储适配、按账号限频的告警及事务重试时的预留归还 |
| 修改 | `.golangci.yml`、`docs/standards/layering.md` | 将封装 Valkey 客户端的 `pkg/usage` 纳入 depguard 的 biz 层禁用清单，登记 data-writer 的只读边界和 biz 可用的纯计算包 `pkg/quota` |
| 删除 | `services/scheduler/internal/biz/quota_test.go` | 唯一的白盒测试随计数器迁至 `pkg/quota/estimate_test.go` |

### 2.2 与计划的偏差

- `TestQuotaSingleRefresh` 直接检查计数器的私有状态，随实现迁移可保持封装。只调整构造、模拟计数函数和调用形式。逐行比对原测试的全部 `require` 断言，内容和顺序未变。scheduler 其余测试文件保持不变。
- 为落实 LAY-22 和 LAY-41，同步修订分层规范与静态检查。新用量读取器依赖 Valkey，业务层须通过数据层端口使用。未增加第三方依赖。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，累计变更行覆盖率 99.79%。
- 迁移前、后均运行 `go test -race -shuffle=on -count=1 ./services/scheduler/...`，全部通过。
- `go test -race -shuffle=on -count=1 -covermode=atomic -coverprofile=tmp/unit-final.out ./pkg/{quota,usage,iamclient} ./services/scheduler/...` 通过。单元语句覆盖率分别为 quota 100%、usage 100%、iamclient 99.3%、scheduler/biz 95.6%。
- `go test -race -count=10 -shuffle=on -run 'Quota' ./pkg/iamclient` 通过。验证 100 租户并发合批、冷热故障、容量淘汰和退出，并覆盖以下边界。
  - 同一租户的重复或乱序广播保留失败退避。高版本广播在首次读取期间也能使结果过期。主库二次确认回退后，按恢复后的租户版本判断后续更新。
  - 用可控并发阻塞八页回源。第九页获得执行名额前，同步 Get 仍可独立返回。异步批查随后只读取剩余 99 个租户。
  - 调用前已过期的上下文不会触发读取。回源途中达到调用方截止时间，调用方收到截止错误，其他读取复用旧值和退避结果。发起者显式取消后等待者可以重试。
- `go test -race -shuffle=on -count=1 -tags integration -coverprofile=tmp/all-it.out ./pkg/{quota,usage,iamclient} ./services/scheduler/...` 通过。真实 Valkey 只读 ACL 下核对 100 个租户的用量，覆盖跨前缀访问与写入被拒绝，scheduler 的崩溃恢复、持久化与服务装配测试通过。
- `go test -run='^$' -fuzz='^FuzzDecodeConnection$' -fuzztime=30s -parallel=2 ./pkg/usage` 与相同参数的 `FuzzDecodeDaily` 均通过，分别执行 298215、251139 次。
- `golangci-lint run --allow-parallel-runners ./pkg/{quota,usage,iamclient}/... ./services/scheduler/...`、`golangci-lint run --allow-parallel-runners --build-tags=integration ./pkg/usage/...` 均零告警。`npx --yes markdownlint-cli2@0.24.0` 和 `git diff --check` 通过。

### 2.4 遗留问题与后续事项

QT-1 提供 IAM 生成接口。QT-3 实现主库查询，QT-4 至 QT-6、QT-11 和 QT-12 等后续任务接入配额执行方。实际部署的 Valkey 读取权限、用量采样和日结算由 QT-8 接入。本次保留 scheduler 现有配置和调用行为。
