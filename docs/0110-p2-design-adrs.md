# 0110 P2 服务设计依赖的 ADR

| 项目 | 内容 |
|---|---|
| 编号 | 0110 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0100 P2 数据面共享契约冻结](0100-p2-data-plane-contracts.md)、[0109 接受 P2 依赖的五份 ADR](0109-p2-dependent-adr-acceptance.md)、[ADR 索引](adr/README.md) |

## 一、计划

### 1.1 背景与目标

P2 各服务设计中有五项决策影响架构、跨服务契约或安全边界，需要 ADR；connector 与 push 还依赖仍为「提议」的 ADR-0031、0032。仓库所有者于 2026-12-24 对这些事项作出决定。本次写成 ADR 并接受，使后续的服务设计（0101～0108）有可引用的依据。

### 1.2 范围

- 做：
  - 新增五份 ADR，0042～0045 接受，0046 在剩余风险经所有者重新确认之前保持「提议」：

    | ADR | 决定 |
    |---|---|
    | 0042 | script-runner 在内存受限的执行子进程中运行租户脚本，超时终止子进程 |
    | 0043 | 没有 PostgreSQL 的服务对登记过的写操作同步发布审计，确认后才执行，部分取代 ADR-0028 |
    | 0044 | 定时器配额按有时限的缓存计数近似判定，部分取代 ADR-0040 约定 9 |
    | 0045 | 会话吊销、租户停用与用户授权变化广播给 push 的每个副本，约 5 秒内断开连接，广播丢失时以令牌到期兜底；部分取代 ADR-0026 约定 10 |
    | 0046 | data-api 专用 taosAdapter 不能阻止写入，接受剩余风险并以只读句柄、关闭协议插件、告警与网络策略补偿 |

  - ADR-0031、0032 对照 P1 代码核对订正后接受。
  - 修订直接受这些 ADR 影响的规范条款，更新 ADR 索引。
- 不做：生产代码、proto 字段与部署改动；数据面共享契约与各服务设计的配套修订（随 0101～0108 逐个完成）；仍为提议的 ADR-0021、0022。

### 1.3 方案要点

1. ADR 正文以设计阶段的实测数据与方案比较为依据，草案由对应服务的设计者提出。
2. ADR-0031、0032 的决策不变，只订正与已实现代码、规范不一致的表述；发现需要取舍的问题时先请所有者决定。
3. 规范只修订由 ADR 直接决定的条款，服务各自的登记随服务设计提交。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动；约束 script-runner、connector、processor、scheduler、push、data-api 的设计与实现 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无字段变化，`AuditRecord`、租户状态与令牌失效事件只改注释；MQ-19 增加 push 的受控例外，审计发布增加同步方式 |
| 配置 / 部署 | 无；NATS 授权与 taosAdapter 配置要求写入规范，随服务实现落实 |

### 1.5 风险与回滚

ADR 接受后正文不再修改，后续变化只能由新 ADR 取代。提交前核对 ADR 与定稿的服务设计一致。

### 1.6 验证方式

核对七份 ADR 之间及其与已接受 ADR、规范、服务设计的一致性；执行 `make docs-lint` 与 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/adr/0042-script-execution-subprocess.md` | 脚本执行子进程 |
| 新增 | `docs/adr/0043-synchronous-audit-without-postgresql.md` | 没有 PostgreSQL 的服务同步审计 |
| 新增 | `docs/adr/0044-scheduler-timer-quota-approximation.md` | 定时器配额近似判定 |
| 新增 | `docs/adr/0045-push-session-revocation-broadcast.md` | push 的吊销广播 |
| 新增 | `docs/adr/0046-tdengine-reader-write-risk-acceptance.md` | TDengine 查询通道的写入风险 |
| 修改 | `docs/adr/0031-apigw-state-loss-detection-and-recovery.md`、`0032-apigw-delegation-read-audit.md` | 对照代码订正后接受 |
| 修改 | `docs/adr/README.md` | 索引、主题与下一个可用编号 |
| 修改 | `docs/standards/security.md`、`logging.md`、`messaging-nats.md`、`database-postgresql.md`、`database-tdengine.md` | SEC-41、SEC-80、SEC-120、LOG-01、MQ-19、MQ-38、MQ-44、MQ-65、PG-46、TD-48、TD-55 与登记表 |
| 修改 | `docs/architecture/platform-design.md`、`docs/design/data-plane.md` | 审计分工、吊销、TDengine 读写边界；契约 Q7 标为已决定 |
| 修改 | `docs/design/apigw.md` | 与两份 ADR 的订正同步，剩余风险增加 R-8、R-9 |
| 修改 | `api/proto/iot/event/v1/audit_record.proto`、`api/proto/iot/iam/v1/events.proto` 与生成代码 | 只改注释：审计同步发布的两项例外与相应字段取值；push 作为租户停用与令牌失效事件的消费方 |
| 修改 | `services/apigw/server/register_aksk_integration_test.go` | 新增纪元与 nonce 同时丢失后拒绝重放的集成测试 |

### 2.2 与计划的偏差

- **ADR-0046 没有接受**。所有者批准时依据的结论是「可以写入或覆盖，不能删除或改表」。本次在 TDengine 3.4.3.9 上补测发现，经专用 taosAdapter 的 WebSocket schemaless 写入可以新建超级表，并给已有的超级表加列、加标签、加宽字符串列，且不进入 SQL 与 STMT 日志。剩余风险大于批准时的描述，因此正文按实测改写，增加「schema 管理器定期核对结构」的补偿措施，状态保持「提议」，等待重新确认。
- ADR-0031 的确认方式要求验证「纪元与 nonce 一起丢失后，重放同一签名请求被拒绝」，此前只有单测。本次补充集成测试 `TestAccessKeyNonceLossRecovery`，因此包含一处测试代码改动。
- `AuditRecord` 的 proto 注释是审计契约的一部分，随 ADR-0032、0043 一并修订；字段与编号不变。

ADR-0031、0032 的订正都是表述与实现不一致之处，没有发现实现方向与决定相反的情况。主要订正：

| ADR | 订正 |
|---|---|
| 0031 | durable 新建时从回调之前的 `LastSeq + 1` 开始投递；`_synced` 在重建完成时更新；每个副本启动时都做一次全量重建；未知租户的处理；Cluster 下 nonce 部分丢失不会被发现；缺口判断误报的条件与代价 |
| 0032 | 审计主键为（`id`, `created_at`）；apigw 不重试发布；后端超时返回 503 且没有审计记录；`resource_type`、`resource_name`、`result` 的实际取值 |

### 2.3 验证结果

- 复核：两份既有 ADR 逐条对照代码与配置核对；五份新 ADR 与规范修订由未参与编写者复核，18 组发现全部核实并处理。
- TDengine 补测（3.4.3.9，独立容器，拒绝规则只放行 `SELECT`，协议插件全部关闭）：`CREATE STABLE`、`ALTER STABLE` 被拒绝；schemaless 新建 `evil` 成功；对已有的 `prop_a` 增加列 `newcol`、标签 `newtag`，`name` 由 `VARCHAR(8)` 变为 `VARCHAR(64)`。
- NATS 补测（2.15.2，独立容器）：见 2.4 节第 2 条。
- `go test -race -count=3 -tags integration -run 'TestAccessKeyNonceLossRecovery|TestAccessKeyAuth$' ./server/`（`services/apigw`）：通过。
- `make ci` 的全部检查项（分三组并行执行）：通过。
- `make lint-breaking`：通过。

### 2.4 遗留问题与后续事项

1. **ADR-0046 待所有者重新确认**。确认之前 data-api 不在生产环境上线，不影响设计与实现。
2. **apigw 缺口判断误报**：在 NATS 2.15.2 上复现。durable 已处理全部匹配消息，之后只有其他 subject 的消息，旧消息过期后 `AckFloor.Stream` 仍为 1，而 `FirstSeq` 已为 9，满足缺口条件。租户变更不频繁的部署中，每次启动 apigw 副本都会使已认证请求短暂返回 503。ADR-0031 约定 3 允许收窄判定条件，须另立改动修复 `pkg/mq` 的判定，优先于生产部署。
3. 新 ADR 对应的契约与服务设计修订随 0101～0108 提交，包括：SEC-131 与契约 §12.7 的脚本验收（0106）；契约 §5.15、§6.3、§6.5、§11.1 与 iam 设计的事件消费方（0107）；契约 §8.2 与 `iot.scheduler.v1` 的配额注释（0105）；契约 §10.2、§11.3（0103）；`iot.script.v1` 的隔离说明（0106）。实现随各服务完成。
4. ADR-0021、0022 仍为提议，分别在 P6（LwM2M）与 P9（视频）之前评审。
