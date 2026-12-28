# 日志规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 所有服务与应用的运行日志；apigw 与 push 的访问日志；与业务审计、设备报文日志的边界 |
| 依据 | AGENTS.md §5；设计文档 §5.12、§7.4；[ADR-0011 可观测性标准栈](../adr/0011-observability-standard-stack.md) |
| 门禁 | forbidigo（禁止 `fmt.Print*`、标准库 `log`）、depguard（禁止 logrus、zap）、代码评审 |
| 相关 | [可观测性规范](observability.md)、[错误码规范](error-codes.md)、[安全规范](security.md) |

## 1. 四类「日志」的区分

平台里有四类经常被统称为「日志」的数据，存储、受众和保留期完全不同，不得混用：

| 类别 | 内容 | 产生方 | 存储 | 受众 |
|---|---|---|---|---|
| 运行日志 | 服务运行状态、错误、诊断信息 | 所有服务，经 `pkg/log` 输出到 stdout | Loki（经 OTel Collector 采集） | 平台运维、开发 |
| 访问日志 | 每个北向 HTTP 请求一行；push 另有实时连接认证与关闭各一行 | apigw、push（INFO 级完整留存）；其他服务的访问记录只在 DEBUG 级可见（第 8 节） | Loki | 平台运维、安全 |
| 业务审计 | 谁在何时对什么资源做了什么，含变更前后值 | 各服务通过 outbox 发到 `AUDIT` 流（例外见 LOG-01） | iam 的 PostgreSQL 月分区表（保留 ≥ 180 天） | 租户管理员、审计管理员 |
| 设备报文与规则执行记录 | 设备上下行报文元数据（上行默认只有异常与模拟报文，产品开启调试时为全部，ADR-0054）、连接日志、规则执行记录 | connector、processor、rule 经 `TRACE` 流 | TDengine（`iot_trace`、`iot_ops`） | 租户（产品功能，通过 API 查询） |

- **LOG-01 禁止**：用运行日志代替业务审计；审计必须走 outbox，保证与业务数据同事务、不丢失。例外有两项，都同步发布并等待确认：① apigw 对代租户读操作的审计，读请求没有业务事务，发布失败即拒绝请求（ADR-0032）；② 没有 PostgreSQL 的服务对登记过的写操作的审计，执行前的记录发布失败即不执行，执行后另写实际结果（ADR-0043；当前登记 connector 的 `DisconnectDeviceSession`，processor 的 `OpenProcessorScriptCircuit`、`ResetProcessorScriptCircuit`）。
- **LOG-02 禁止**：把设备报文正文写入运行日志；报文属于租户数据，只在产品开启调试或出错时存入 TDengine `msg_log`（≤ 16KB）。

## 2. 技术要求

- **LOG-10 必须**：使用 `pkg/log`（基于 `log/slog` 的 JSON Handler），输出到 stdout，一行一条 JSON。
- **LOG-11 禁止**：`fmt.Print*`、标准库 `log`、内建 `print`（forbidigo）；logrus、zap 等第三方日志库（depguard）。
- **LOG-12 必须**：logger 通过构造函数注入（`*slog.Logger`，来自 `app.Logger()`），记录时使用带 ctx 的方法（`InfoContext`、`ErrorContext`、`LogAttrs`），由 `pkg/log` 的 Handler 从 ctx 中提取 trace 与请求级字段。请求级字段用 `log.WithFields(ctx, attrs...)` 放入 ctx；拦截器等边界组件也可以用 `log.Into` / `log.From(ctx)` 传递 logger。
- **LOG-13 禁止**：业务代码调用 `slog.SetDefault` 或使用 `slog.Info` 等包级函数（默认 logger 只由 `pkg/app` 设置一次，供第三方库兜底）。
- **LOG-14 必须**：错误字段统一用 `log.Err(err)` 输出：生成 `error`（错误文本与原因链），errorx 错误另加 `error_reason`。

```go
// 正确：注入 logger，带 ctx 记录，消息固定，变量放属性
func (c *Consumer) handle(ctx context.Context, msg *mq.Message) error {
    if err := c.uc.Apply(ctx, msg.Event()); err != nil {
        c.log.ErrorContext(ctx, "处理设备事件失败",
            slog.String("subject", msg.Subject()),
            slog.Int("attempt", msg.Attempt()),
            log.Err(err),
        )
        return err
    }
    return nil
}

// 错误：标准库 log、拼接字符串、丢失 trace_id 等上下文
log.Printf("处理设备事件 %s 失败: %v", msg.Subject(), err)
```

## 3. 字段规范

### 3.1 固定字段

| 字段 | 含义 | 来源 |
|---|---|---|
| `time` | RFC 3339，纳秒精度（进程时区；镜像默认 UTC，禁止为容器设置本地时区） | slog |
| `level` | `DEBUG` / `INFO` / `WARN` / `ERROR` | slog |
| `msg` | 固定的中文短句 | 调用方 |
| `service` | 服务名（如 `device`） | `app.name` 配置，`pkg/app` 注入 |
| `version` | 构建版本 | `pkg/buildinfo`（ldflags 注入） |
| `env` | `dev` / `test` / `staging` / `prod` | `app.env` 配置 |
| `instance` | 实例标识（K8s 中为 Pod 名） | `app.instance_id` 配置，默认主机名 |
| `trace_id`、`span_id` | 当前追踪上下文 | OTel span（ctx） |
| `request_id` | 请求 ID，与响应头 `X-Request-Id`、错误体 `requestId` 一致 | 网关生成，经 metadata `x-request-id` 传递；grpcx 拦截器写入 ctx |
| `tenant_id` | 租户 | 认证主体（`pkg/principal`），经 `log.WithFields` 写入 ctx |
| `user_id` | 操作用户或应用（AK） | 认证主体（`pkg/principal`），经 `log.WithFields` 写入 ctx |
| `device_id` | 设备 | 设备链路的 ctx，或显式属性 |

ctx 中没有的字段不输出，不写空值。

### 3.2 常用业务字段

| 字段 | 含义 | 示例 |
|---|---|---|
| `error` | 错误文本及原因链（`log.Err`） | `"INTERNAL: 服务内部错误: 查询设备 …: connection refused"` |
| `error_reason` | errorx 错误的 reason（`log.Err` 自动输出） | `DEVICE_NOT_FOUND` |
| `code` | gRPC 访问日志中的状态码名 | `NotFound` |
| `method` | gRPC 访问日志为完整方法名；HTTP 访问日志为请求方法 | `/iot.device.v1.DeviceService/GetDevice`、`GET` |
| `path` | HTTP 请求路径（不含查询串） | `/api/v1/devices/0193f1c2-…` |
| `route` | HTTP 路由模板（不是实际路径） | `/api/v1/devices/{id}` |
| `status` | HTTP 状态码 | `404` |
| `bytes`、`remote`、`user_agent` | HTTP 响应字节数、客户端地址、User-Agent | — |
| `duration_ms` | 耗时（整数毫秒） | `12` |
| `product_id`、`mid` | 产品、消息 ID | — |
| `subject`、`stream`、`consumer`、`attempt` | NATS 消息上下文与投递次数 | — |
| `node` | connector 节点名 | `connector-mqtt-3` |
| `stack` | 堆栈，只在 recover 到 panic 时输出 | — |

- **LOG-20 必须**：字段名用 snake_case；同一含义在所有服务中使用同一个字段名（以本表为准，新增通用字段先补充本表）。
- **LOG-21 必须**：`msg` 是固定的中文短句，不拼接变量；变量一律放在属性里（便于聚合检索）。
- **LOG-22 必须**：带单位的数值在字段名中写明单位（`duration_ms`、`size_bytes`）。

日志示例：

```json
{
  "time": "2026-11-07T08:30:00.123456789Z",
  "level": "ERROR",
  "msg": "gRPC 调用失败",
  "service": "device",
  "version": "v0.1.0",
  "env": "prod",
  "instance": "device-7c9f6b5d8-x2kqp",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "request_id": "0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55",
  "tenant_id": "0193f1a0-0c1d-7e2f-8a3b-4c5d6e7f8091",
  "user_id": "0193f1a0-55aa-7b0c-9d1e-2f3a4b5c6d7e",
  "method": "/iot.device.v1.DeviceService/GetDevice",
  "code": "Internal",
  "duration_ms": 12,
  "error": "INTERNAL: 服务内部错误: 查询设备 0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55: connection refused",
  "error_reason": "INTERNAL"
}
```

（实际输出为单行 JSON，此处为便于阅读做了换行。）

## 4. 级别

| 级别 | 用途 | 示例 | 生产默认 |
|---|---|---|---|
| `DEBUG` | 开发与排障的细节；成功的 RPC / HTTP 访问记录 | 解析出的中间结果、缓存命中情况 | 关闭，可通过管理端口 `PUT /loglevel` 动态开启 |
| `INFO` | 低频的重要状态变化 | 服务启动与停止、配置加载完成、leader 切换、消费者启动、客户端错误类（4xx）请求失败 | 开启 |
| `WARN` | 可自动恢复或已降级的异常，需要关注但无需立即处理 | 依赖重试后成功、熔断打开、认证失败、越权访问被拒绝 | 开启 |
| `ERROR` | 请求或任务失败且需要处理 | 服务端错误类（5xx）、消息超过最大投递次数进入 DLQ、后台任务失败 | 开启 |

- **LOG-30 必须**：按上表选择级别；ERROR 应能对应到告警或待处理的问题，不能把预期内的业务失败（如设备不存在）记为 ERROR。
- **LOG-31 禁止**：库代码调用 `os.Exit` 或记录后退出；只有 `main` 可以在启动失败时记录 ERROR 后以非零状态退出。
- **LOG-32 必须**：panic 只在边界 recover，记录 ERROR 并附 `stack` 字段。

## 5. 只在边界记录一次

- **LOG-40 必须**：错误只在边界记录一次：gRPC/HTTP 拦截器、消息消费者入口、后台任务入口、`main`。biz、data 只包装并返回错误。
- **LOG-41 禁止**：「记录后又返回」——同一个错误在调用链中被多次记录会制造噪音并误导排查。

```go
// 错误：data 层记录后又返回，边界还会再记一次
if err != nil {
    r.log.ErrorContext(ctx, "查询设备失败", log.Err(err))
    return nil, err
}

// 正确：只包装上下文，交给边界记录
if err != nil {
    return nil, fmt.Errorf("查询设备 %s: %w", id, err)
}
```

例外：被吞掉的错误（降级、重试后成功、后台清理失败但不影响主流程）必须在吞掉的位置以 WARN 记录一次，因为它不会再到达边界。

## 6. 脱敏

- **LOG-50 必须**：敏感数据不得以明文出现在日志中，包括：口令、令牌（JWT、refresh token）、设备密钥、AK secret、渠道凭据、私钥、`Authorization` 与 `Cookie` 头、预签名 URL（含签名参数）、数据库连接串中的口令。
- **LOG-51 必须**：敏感值用 `log.Secret` 类型承载（实现了 `slog.LogValuer` 与 `fmt.Stringer`，日志与 `%v` 输出恒为 `******`），在类型层面保证脱敏，而不是依赖调用方记得处理；其他需要脱敏的自定义类型同样实现 `slog.LogValuer`：

  ```go
  logger.InfoContext(ctx, "连接数据库", slog.String("host", cfg.Host), slog.Any("password", log.Secret(cfg.Password)))
  // 输出：... "password":"******"
  ```

- **LOG-52 必须**：个人信息（手机号、邮箱、身份证号、精确位置轨迹）默认不记录；确需记录时用 `log.Mask(s, keep)` 保留首尾各 `keep` 个字符（如 `log.Mask("13812345678", 3)` 得到 `138*****678`），符合 PIPL 的最小必要原则。
- **LOG-53 禁止**：记录完整的请求体、响应体、SQL 参数和设备报文；需要排查时使用追踪、DEBUG 级别的摘要或产品的调试功能。

## 7. 采样与性能

- **LOG-60 必须**：高频路径（connector、processor、data-writer 的逐条消息处理）不写逐条的 INFO 日志，用指标表达吞吐与错误率；逐条诊断信息只能是 DEBUG。
- **LOG-61 必须**：高频日志采样，防止故障时日志风暴拖垮节点和 Loki。`pkg/log` 的采样处理器（`app.log.sampling`）按「级别 + 消息文本」计数：每个窗口（`tick`，默认 1s）内前 `first` 条（默认 100）全部输出，之后每 `thereafter` 条（默认 100，0 表示全部丢弃）输出 1 条；**ERROR 及以上永不采样**。被丢弃的条数计入指标 `iot_log_sampling_dropped_total{level}`。服务进程默认开启（`app.DefaultConfig`），排障时可通过 `app.log.sampling.enabled=false` 关闭。
  - 采样键是消息文本，因此消息必须是固定文本，变化的内容放在属性中（LOG-10）；把 ID 拼进消息会让每条日志各自计数，采样失效。
  - ERROR 不采样意味着高频路径上的 ERROR 必须由调用方控制频率：同一原因的错误只在边界记录一次（GO-45），批量处理的失败按批汇总为一条，并用指标表达错误率。
- **LOG-62 推荐**：构造开销大的属性用 `LogValuer` 延迟计算，或先判断 `logger.Enabled(ctx, level)`；热路径使用 `LogAttrs` 与类型化的 `slog.String`/`slog.Int`，避免 `slog.Any` 的反射开销。

## 8. 访问日志

`pkg/httpx` 的 `AccessLog` 中间件和 `pkg/grpcx` 的访问日志拦截器为每个请求记录一行，级别随结果而定：

| 组件 | 成功 | 客户端错误类（4xx） | 服务端错误类（5xx） | 字段 |
|---|---|---|---|---|
| HTTP（`httpx.AccessLog`） | 由调用方指定：后端 DEBUG，apigw 与 push INFO（LOG-71）「HTTP 请求」 | INFO「HTTP 请求被拒绝」（401、403 为 WARN） | ERROR「HTTP 请求失败」 | `method`、`path`、`route`、`status`、`bytes`、`duration_ms`、`remote`（TCP 对端）、`user_agent`，以及 ctx 中的固定字段与内层处理器追加的字段（apigw：`client_ip`、`principal_type`、`auth`、`rpc`、`error_reason` 等） |
| gRPC（grpcx 拦截器） | DEBUG「gRPC 调用」 | INFO「gRPC 调用被拒绝」 | ERROR「gRPC 调用失败」 | `method`、`code`、`duration_ms`、`error`、`error_reason`，以及 ctx 中的固定字段 |

- **LOG-70 必须**：北向入口（LOG-71）以外的服务直接使用上述组件，失败请求因此在边界记录且只记录一次（第 5 节），成功请求只在 DEBUG 级别可见。
- **LOG-71 必须**：apigw 与 push 是北向入口，访问日志必须完整：生产环境中成功请求也要以 INFO 级别留存一行（满足安全审计与排障需要）。两者以 `httpx.AccessLog(logger, slog.LevelInfo)` 记录，且使用不经采样的日志器（LOG-61 的采样会丢弃同一消息的高频日志）；客户端地址以 SEC-67 还原的 `client_ip` 为准，`remote` 只是 TCP 对端（apigw 设计第 14 节）。内层处理器经 `httpx.AddLogAttrs` 追加字段，不采样日志器由 `(*app.App).AccessLogger()` 提供。push 的 WebSocket 在握手之后才认证，另以同一日志器记录连接的认证与关闭（[push 设计](../design/push.md) §15.2）。
- **LOG-72 必须**：访问日志不记录查询串、请求体和响应体；`route` 使用路由模板（未匹配时为 `unmatched`）。健康检查与指标端点位于独立的管理端口，不经过访问日志中间件。

## 9. 采集与检索

- 采集链路：stdout → OTel Collector（DaemonSet，filelog receiver）→ Loki（OTLP）。
- **LOG-80 必须**：Loki 索引标签只用低基数的资源属性（服务名、命名空间、环境）；`tenant_id`、`device_id`、`trace_id`、`request_id` 只作为日志内容或结构化元数据，禁止作为索引标签。
- 日志通过 `trace_id` 与 Tempo 追踪互相跳转（Grafana 数据源关联，见 [可观测性规范](observability.md)）。

LogQL 检索示例：

```logql
{service_name="device"} | json | level="ERROR" | tenant_id="0193f1a0-0c1d-7e2f-8a3b-4c5d6e7f8091"
```

## 10. 评审检查要点

- [ ] 没有 `fmt.Print*`、标准库 `log`；logger 注入并带 ctx 记录
- [ ] `msg` 固定，变量放属性，字段名符合第 3 节
- [ ] 错误只在边界记录一次；被吞掉的错误有 WARN
- [ ] 没有敏感信息、个人信息、报文正文
- [ ] 高频路径没有逐条 INFO 日志；消息文本固定（采样按消息文本计数）；ERROR 不会逐条刷屏
- [ ] 审计需求通过 outbox 实现（LOG-01 的两项例外除外），而不是写日志
