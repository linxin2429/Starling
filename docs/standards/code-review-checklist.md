# 代码评审清单

| 项目 | 内容 |
|---|---|
| 适用范围 | 所有提交（含 AI 编码代理产出的代码）在合入 `main` 前的评审；本地开发阶段由提交者按本清单自查 |
| 依据 | AGENTS.md §2、§5–§9；设计文档 §7.7；`docs/standards/` 各规范 |
| 用法 | 评审意见引用规则编号（如「GO-45」）；不适用的条目跳过，不需要逐条回复 |
| 相关 | [Git 工作流](git-workflow.md)、[完成定义](definition-of-done.md)、[开发规范索引](README.md) |

## 1. 评审流程

```mermaid
flowchart TD
  start["收到评审请求"] --> gate{"make ci 已通过<br/>改动记录已新增"}
  gate -->|"否"| back["退回：先满足前置条件"]
  gate -->|"是"| intent["读改动记录：目标、范围、影响面、验证方式"]
  intent --> design{"是否需要 ADR<br/>或设计文档更新"}
  design -->|"缺失"| back
  design -->|"齐全"| code["按本清单第 3 节逐类检查代码与测试"]
  code --> verdict{"有阻断问题"}
  verdict -->|"有"| changes["要求修改，引用规则编号"]
  verdict -->|"无"| approve["批准，Squash Merge"]
  changes --> code
```

- **前置条件**：`make ci` 通过；新增了改动记录且「实际改动」已补全；提交信息符合 Conventional Commits；改动规模适中（建议有效改动不超过 400 行，不含生成代码），过大时要求拆分。
- **意见分级**：
  - **阻断**：违反「必须 / 禁止」、存在缺陷或安全问题，修复后才能合入；
  - **建议**：违反「推荐」或有更好的写法，可在后续改动记录中处理，但需提交者回应；
  - **疑问**：不理解的地方，提交者解释后补充注释或文档。
- **AI 代理产出的代码**与人工代码使用同一标准；重点检查是否编造了不存在的 API、是否遗漏错误处理和测试、是否越过了分层与模块边界。

## 2. 改动记录、ADR 与文档

- [ ] 改动记录的计划与实际改动一致；偏差写明了原因；验证结果是实际执行的命令与输出摘要（[文档规范](documentation.md)）
- [ ] 影响架构、技术选型或跨服务契约的决策有 ADR，已更新 ADR 索引
- [ ] 行为变化同步更新了设计文档、协议规范、runbook、配置说明；图全部为 Mermaid
- [ ] 新增第三方依赖在改动记录中写明了理由、许可证与备选方案（DEP-10）

## 3. 检查项

### 3.1 正确性

- [ ] 实现满足改动记录中的目标与验收标准；边界条件（空值、零值、最大值、重复请求、并发请求）有处理
- [ ] 错误路径与正常路径同样被测试覆盖；没有被忽略的返回值（GO-43）
- [ ] 枚举 switch 覆盖全部取值或有 `default`（GO-38）；类型断言使用 `v, ok` 形式
- [ ] 时间语义正确：UTC 存储、事件时间与处理时间区分、时区只用于展示与日界（GO-81～GO-83）
- [ ] 资源（连接、文件、`rows`、响应体）都被关闭（GO-102）
- [ ] 新增的状态机有完整的状态与转换定义，非法转换被拒绝

### 3.2 分层与依赖

- [ ] 依赖方向为 `service → biz ← data`；biz 不引用基础设施客户端、传输层、生成的 proto 代码或基础设施类 `pkg` 包（LAY-20～LAY-23）
- [ ] 服务之间只通过 gRPC 生成客户端或事件契约交互，没有访问其他服务的库、表或 key（LAY-40、LAY-41）
- [ ] 依赖在 `server` 中手动构造注入，没有 `init()` 副作用和全局可变状态（LAY-30～LAY-33、GO-70～GO-75）
- [ ] 模块依赖符合依赖矩阵，本地依赖有正确的 replace（`make lint-arch`）

### 3.3 并发

- [ ] 每个 goroutine 都有所有者与退出路径，使用 errgroup 等待并传播错误（GO-60～GO-62）
- [ ] 共享状态有锁或原子操作保护，锁的粒度合理，没有在持锁时做 I/O
- [ ] channel 由发送方关闭，缓冲大小有依据（GO-63）
- [ ] ctx 作为第一个参数并沿调用链传递；循环与阻塞等待响应取消（GO-50～GO-55）
- [ ] 消费者与后台任务在优雅退出时不丢消息、不 ack 未完成的处理（MQ-62、MQ-63、OBS-61）

### 3.4 错误处理

- [ ] 领域错误使用 errorx 哨兵（biz）或生成的错误原因枚举（service / data），返回副本而不修改哨兵（ERR-20、ERR-24）
- [ ] 底层错误用 `%w` 包装并补充上下文；用 `errors.Is` / `errors.As` 判断（GO-41、GO-42）
- [ ] data 层把驱动错误翻译为领域错误（GO-46、PG-47）
- [ ] 错误码选择正确：BOLA 返回 `NOT_FOUND`，并发冲突返回 `ABORTED`，状态不允许返回 `FAILED_PRECONDITION`（[错误码规范](error-codes.md) 第 2 节）
- [ ] 新 reason 先在 proto 枚举中定义、全局唯一，biz 哨兵与之一致并有一致性测试，已注册英文消息模板（ERR-01～ERR-12、ERR-20、ERR-42）
- [ ] 对外错误信息不泄露内部细节（ERR-31、ERR-32）

### 3.5 日志

- [ ] 使用注入的 logger 并带 ctx 记录；没有 `fmt.Print*`、标准库 `log`（LOG-10～LOG-13）
- [ ] 错误只在边界记录一次；被吞掉的错误有 WARN（LOG-40、LOG-41）
- [ ] `msg` 固定、变量放属性、字段名符合约定（LOG-20～LOG-22）
- [ ] 级别合理；高频路径没有逐条 INFO，WARN/ERROR 有采样（LOG-30、LOG-60、LOG-61）
- [ ] 没有记录密钥、令牌、个人信息、报文正文（LOG-50～LOG-53）

### 3.6 安全

- [ ] 没有硬编码的密钥与口令；新的敏感字段使用信封加密并带 `key_version`（SEC-01、SEC-04、SEC-20～SEC-25）
- [ ] 外部地址的访问经过 `pkg/egress`（SEC-70）；用户脚本只在 script-runner 中执行（SEC-80～SEC-82）
- [ ] 输入在边界校验，解析类代码有上限与 fuzz 测试；SQL 全部参数化（SEC-60～SEC-66、PG-39）
- [ ] 每个新 RPC 声明了 `(iot.common.v1.auth)`，变更类操作 `audit: true`（API-120～API-124）
- [ ] 密码学用法符合要求：`crypto/rand`、常量时间比较、允许的算法（SEC-30～SEC-34）
- [ ] 新增依赖的许可证与漏洞已检查（`make license-check`、`make vuln`）

### 3.7 多租户

- [ ] `tenant_id` 来自认证主体，没有从请求参数或消息体中直接取用（SEC-51、API-16）
- [ ] 按 ID 访问资源时校验了租户归属、数据范围与资源授权（SEC-52）
- [ ] PostgreSQL 租户表启用 `ENABLE` + `FORCE` RLS，操作在 `pkg/db` 事务入口内执行，查询显式带 `tenant_id`（PG-22～PG-29）
- [ ] TDengine 查询带 `tenant_id`、时间范围与 LIMIT（TD-40）；NATS subject、Valkey key、S3 key、进程内缓存 key 带租户（SEC-55）
- [ ] 新的租户表或 API 加入了越权矩阵与 RLS 隔离测试

### 3.8 API 与契约

- [ ] 资源名、方法、HTTP 映射符合 AIP 落地约定（API-10～API-22）
- [ ] 更新使用 PATCH + `update_mask`，可更新字段有白名单（API-30～API-32）；并发修改的资源有 etag（API-40～API-42）
- [ ] List 有分页且有上限（API-50～API-53）；写操作支持 `request_id`（API-80～API-83）
- [ ] 请求字段有 protovalidate 规则，每个字段有 `field_behavior` 与注释（API-04、API-110～API-112）
- [ ] 契约变更向后兼容，`make lint-breaking` 通过；不兼容变更走新版本（API-130～API-133、MQ-68～MQ-71）

### 3.9 数据与消息

- [ ] 新表有必备列、COMMENT、显式命名的索引与约束，没有物理外键（PG-08～PG-21）
- [ ] 迁移只前滚、兼容 N-1，大表变更按安全做法执行，迁移中没有租户表 DML（PG-48～PG-57）
- [ ] 没有 `SELECT *`、N+1 查询、深 `OFFSET`；事务内没有外部调用（PG-38～PG-43）
- [ ] TDengine：标签只放不可变 ID，DDL 只由 schema 管理器执行，写入全部成功才 ack（TD-21～TD-36）
- [ ] 事件经 outbox 发出；消费者声明了幂等手段，有副作用的处理使用 inbox（MQ-32～MQ-42）
- [ ] subject 不含设备级 token，由 `pkg/mq` 构造；消息头齐全；新 subject 与 consumer 已登记（MQ-05、MQ-13～MQ-31、MQ-45）

### 3.10 性能

- [ ] 热路径（接入、处理、写入）没有同步跨服务调用（LAY-43），没有不必要的分配与反射（GO-105）
- [ ] 批量操作有批大小上限；可预知长度的切片预分配（GO-33、PG-41、TD-34）
- [ ] 大表上的新查询有索引支撑，并附 `EXPLAIN (ANALYZE, BUFFERS)`（PG-37）
- [ ] 背压与限流到位：`MaxAckPending`、发布失败回传、按租户限流（MQ-53～MQ-57）
- [ ] 缓存有容量上限、过期时间与失效策略；进程内缓存 key 带租户

### 3.11 可观测性

- [ ] 入口使用标准埋点；新增业务指标命名、单位、标签符合约定，没有高基数标签（OBS-01～OBS-15）
- [ ] 异步边界（NATS、outbox、后台任务）正确传播追踪上下文（OBS-31、OBS-32、OBS-43）
- [ ] `/readyz` 覆盖新增的关键依赖且带超时，`/healthz` 不检查外部依赖（OBS-60）
- [ ] 新增或修改的告警有 severity、runbook 与 `runbook_url`，看板与 SLO 已同步（OBS-70～OBS-81）

### 3.12 测试

- [ ] 新代码有单元测试，缺陷修复带回归测试；测试在 `-race -shuffle=on` 下稳定，没有 sleep 与真实时钟（TEST-02、TEST-04、TEST-05、TEST-11）
- [ ] 表驱动、断言有语义，没有空断言测试（TEST-09、TEST-13、TEST-56）
- [ ] mock 只针对自己定义的接口，生成位置与命名正确（TEST-18～TEST-23）
- [ ] data 层有集成测试：迁移、注释、RLS、错误翻译（TEST-24～TEST-27）
- [ ] 解析类代码有 fuzz 测试（TEST-32～TEST-34）
- [ ] 覆盖率达标且阈值没有被下调（`make cover-check`，TEST-52～TEST-55）

### 3.13 配置与部署

- [ ] 新配置项有注释、默认值与校验；密钥通过 `_FILE` 注入，输出时包装为 `log.Secret`，没有整体打印配置（CFG-06、CFG-10～CFG-12、CFG-30～CFG-42）
- [ ] 业务代码没有直接读取环境变量；新的开发默认口令已加入拒绝列表（CFG-03、CFG-52）
- [ ] 部署相关变更（Helm、NetworkPolicy、探针、资源限制）与代码同步，容器安全设置符合要求（SEC-100～SEC-102）

### 3.14 兼容性与发布

- [ ] 数据库迁移、事件契约、API、配置项的变更兼容 N-1 版本，支持滚动升级（PG-51、MQ-70、API-130）
- [ ] 破坏性变更在提交信息中标注 `!` 与 `BREAKING CHANGE:`，并写明迁移与回滚方式（[Git 工作流](git-workflow.md)）
- [ ] 有明确的回滚方式；功能开关默认关闭未完成的功能（CFG-63）
- [ ] 用户可感知的变化已记入 CHANGELOG 的 `[Unreleased]`

## 4. 提交者自查

提交评审前，提交者至少完成以下几项：

- [ ] `make ci` 通过；改动了数据访问代码时 `make test-integration` 通过；改动了 proto 时 `make lint-breaking` 通过
- [ ] 改动记录已补全「实际改动」，状态为「已完成」
- [ ] 按本清单第 3 节自查，不适用的类别已在改动记录或提交说明中注明
- [ ] 达到 [完成定义](definition-of-done.md) 中对应级别的要求
