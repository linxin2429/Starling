# 0350 把反复违反的文字规则改为检查

| 项目 | 内容 |
|---|---|
| 编号 | 0350 |
| 日期 | 2026-12-31 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [0348](0348-connector-lint.md)、[0349](0349-lint-focus.md)、[测试规范](standards/testing.md)、[安全规范](standards/security.md)、[0258](0258-p3-acceptance.md)、[0292](0292-agent-verification-rules.md) |

## 一、计划

### 1.1 背景与目标

`.claude/rules/tests.md` 的多条规则引用了过去的失败记录，但代码中仍有违反。其中 4 处 `Eventually` 已在 0292 登记，`TestLoginStateUnavailable` 关闭 miniredis 造成的偶发失败先后在 0258、0287 和 0292 登记，都没有修复。敏感字段加密（SEC-04）是安全红线，此前没有自动检查。目标是把其中能机械判定的部分改为检查，修正现有违反，并从规则文件中删去检查已能说明原因的内容。

### 1.2 范围

逐条评估 `tests.md` 中引用过失败记录的规则和 SEC-04：

| 规则 | 现有违反 | 处理 |
|---|---|---|
| 敏感字段加密后落库（SEC-04） | 0 | 检查迁移中的列名、类型和密钥版本 |
| `Eventually` 的条件里不调用 `require` | 直接调用 4 处 | 增加语法检查 |
| 不靠关闭 miniredis 模拟故障（0258） | 8 处 | 增加 forbidigo 规则和替代函数 |
| NATS 容器等待启动日志（0207） | 0 | 增加语法检查 |
| 其他就绪条件（0122、0171、0218、0287） | — | 保留文字。各服务的就绪条件不同，语法上无法判定 |
| 真实时限不包含启动和调度耗时（0187、0190、0213） | — | 保留文字。取决于运行时负载 |
| 回调和计数晚于返回（0071、0226、0327） | — | 保留文字。直接断言 `NumPending` 的用例大多已有其他同步条件，禁止后误报较多 |
| 推进假时钟前确认定时器已注册（0056、0291） | — | 保留文字。只移动时间、不触发定时器的写法是合法的 |
| 时间只比较时刻（0271） | — | 保留文字。只发生过一次，GitHub 的 UTC 环境能够发现 |

不做：修改生产代码、数据库结构和已合入的迁移，改写条件中间接断言的约 78 处辅助函数调用。

### 1.3 方案要点

- 新增 `tools/cmd/testcheck`，只解析语法，扫描全部 Go 文件，由 `make lint-test` 运行并计入 `make lint`。
- `migrationlint` 按次序应用同一服务的静态 DDL，对最终的列核对命名、类型和密钥版本。无法确定列的语句直接报错。
- `redistest.Disconnect` 让 miniredis 收到命令后断开连接，端口仍被占用。
- 检查均为只读的单次运行，没有状态转换、并发协议或重试，不建 TLA+ 模型。

### 1.4 影响面

仅影响测试代码、开发工具和文档。服务、接口、数据库、事件、配置和部署无变化。

### 1.5 风险与回滚

误报会阻碍正常提交，漏报会使人误以为已受保护。检查范围和不能发现的情况写入规范。每项检查可独立撤回。

### 1.6 验证方式

每项检查先在未修正的代码上失败，修正后通过，并核对相邻的合法写法不误报。运行受影响的单元与集成测试，独立审查后运行完整 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `tools/cmd/testcheck/` | 检查轮询条件中的致命断言和 NATS 容器的就绪条件，由 `make lint-test` 运行 |
| 新增 | `tools/cmd/migrationlint/secrets.go`、`secrets_test.go` | 核对敏感字段的列，由 `make lint-sql` 运行 |
| 新增 | `pkg/testutil/redistest/` | 断开 miniredis 的连接并保留端口 |
| 修改 | `.golangci.yml` | 禁止关闭 miniredis，`test` 与 `tools` 模块的 forbidigo 豁免改为只针对服务代码的规则 |
| 修改 | `Makefile`、`tools/cmd/migrationlint/main.go`、`main_test.go` | 接入新检查 |
| 修改 | `pkg/latest`、`pkg/mq/inbox`、`services/data`、`services/iam` 的单元测试 | 8 处关闭 miniredis 改为断开连接 |
| 修改 | `pkg/lro`、`pkg/mq/outbox`、`services/device` 的集成测试 | 4 处轮询改用 `EventuallyWithT` |
| 修改 | `.claude/rules/tests.md` | 删去已由检查拦截的内容 |
| 修改 | `AGENTS.md` | 写明敏感字段检查的范围 |
| 修改 | `docs/standards/`、`docs/ops/deployment-lint.md`、`README.md`、`CONTRIBUTING.md` | 写明检查的范围和检查不到的情况 |

### 2.2 与计划的偏差

独立初审提出一个阻断问题和若干漏报，均已修正：

- 断开连接的函数原先放在 `pkg/testutil`，使 15 个模块的 `go.mod` 都要增加 miniredis。改为独立子包后，`make lint-tidy` 通过，没有模块需要修改依赖。
- 迁移检查原先忽略 `ALTER COLUMN TYPE`、`CREATE TABLE AS`、`LIKE`、带模式的类型和带标签的美元引用，也不识别 `ca_key`、`passphrase` 等名称。现在跟踪类型变更，除数值、时间和 UUID 外的类型都按可能存放凭据处理，无法确定列的语句报错。非凭据的登记由列名改为「服务.表.列」。
- `testcheck` 原先只扫描测试文件，并把 `t.Run` 中提到的镜像名误认为启动容器。现在扫描全部 Go 文件，只看 `Run` 的镜像参数。`EventuallyWithT` 用外层用例断言时会被当作本轮通过，与 `Eventually` 等到超时不同，提示分开说明。
- forbidigo 对 `test` 模块整体豁免，miniredis 规则在那里不生效。收窄了豁免。

### 2.3 验证结果

**检查先失败、修正后通过**

| 检查 | 修正前 | 修正后 |
|---|---|---|
| 轮询条件 | `testcheck` 报告 `lro`、`outbox`、`device` 的 4 处 | 3,935 个文件无发现，用时约 1 秒 |
| miniredis | 把其中一处改回 `Close`，以及在 `test/load/pipeline` 加入同样写法，golangci-lint 均报告该行 | 0 项问题 |
| 敏感字段 | 用例中的明文、改名、改类型和缺少密钥版本均报告对应的列 | 84 份迁移通过，登记 7 列非凭据 |
| NATS 就绪 | 用例中的默认条件、只等端口和不可见的选项均报告 | 23 处启动均已等待日志 |

**缺陷复现**

- `Eventually` 的条件中 `require` 失败后，时限 3 秒的用例在 3.00 秒才返回。`waitImport` 和 `waitExport` 的时限是 2 分钟。
- 在 `TestAuthLimiterDegraded` 关闭 miniredis 后，让另一实例监听同一端口，用例失败，期望的降级没有发生。改为断开连接后端口不能被再次监听，由 `TestDisconnect` 核对。

**测试**

- 替换 miniredis 写法的 5 个包以 `-race -shuffle=on` 通过。
- `-tags integration -race` 下，`TestIntegrationLRO`、`TestIntegrationRelayPriorityBacklog`、`TestImportTaskFlow` 和 `TestExportTaskFlow` 通过。

**完整检查**

- 首次 `make ci` 退出码 2。`lint-go` 报告 0 项问题，但修改 `.golangci.yml` 使全部缓存失效，同时有其他会话在压测，超过了 10 分钟时限。`lint-proto` 因终端的 `XDG_CACHE_HOME` 指向没有 buf 模块的目录而连接远端失败，与 0341 相同。
- 时限和检查项不变，把 `XDG_CACHE_HOME` 设为 `~/.cache`，Go 与 lint 缓存仍用原目录，完整重跑 `make ci`，退出码 0，用时 7 分 25 秒。291 个 Go 测试包通过，覆盖率均达标，变更行覆盖率 86.32%。
- `make test-integration MODULES='pkg services/connector services/device'` 首轮退出码 2。`services/device` 通过。`pkg` 只有 `oss` 失败，对象存储返回 500，未修改的 `main` 上整包运行同样失败。`services/connector` 只有 `TestReaperRegistry/standalone` 失败，单独重跑该模块，25 个包全部通过。
- 本批没有修改 `pkg`、数据访问和消息处理的生产代码，没有运行全仓 23 个模块的集成测试。

第二轮独立审查没有阻断问题，三条建议已修正：识别外部表和全局临时表，写明 `DO` 块与函数体不在检查范围内，更正本记录对 `AGENTS.md` 改动的描述。

### 2.4 遗留问题与后续事项

- 轮询条件把外层 `t` 传给辅助函数的调用约 78 处，辅助函数断言失败时仍会等到超时。`testcheck` 不展开函数，这种情况由 `.claude/rules/tests.md` 提示。
- `pkg/dekstore`、`pkg/lro` 和 `pkg/mq/outbox` 的建表语句内嵌在代码中，不在敏感字段检查的范围内。
- `TestReaperRegistry/standalone` 在机器高负载时失败一次，`reaper_integration_test.go:120` 期望过期节点数为 1，实际为 0。该测试程序不含本批修改的包。在 `main` 上限制到单核重复 24 次没有复现，原因未确定。领导者失去租约时会把该指标清零，用例的租约只有 100 毫秒，可从这里查起。
- 本机 `pkg/oss` 的集成测试因对象存储返回 500 失败，0309 也遇到过。根分区已用 96%，剩余 11 GB，尚未证实两者的关系。
