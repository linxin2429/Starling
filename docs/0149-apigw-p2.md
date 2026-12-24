# 0149 数据面网关入口与吊销判定

| 项目 | 内容 |
|---|---|
| 编号 | 0149 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/apigw.md) GW-P2、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 GW-P2 的验收要求，为 P2 核心数据链路交付数据面网关入口与吊销判定。

### 1.2 范围

在 `services/apigw` 和 `configs/apigw.yaml` 更新后端、路由、截止时间、退出与消费者装配。在 `pkg/httpx` 统一还原客户端 IP、增加排除耗时直方图的路由选项。补单测、集成测试与吊销恢复手册。`pkg/mq` 的接口与 JetStream 端判断由 0125 提供。

### 1.3 方案要点

匹配前取全局最大时限，匹配后在认证之前收紧。command 最长等待 33 秒，2 条同步路由保留计数并跳过耗时直方图。以吊销 TTL、租户状态同步时刻计算消费覆盖范围。合并客户端 IP 还原，保留 push 专用前缀。按已生成的服务契约检查路由数、不可回放集合与 OpenAPI。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | services/apigw、pkg/httpx、pkg/mq |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 按 GW-P2 对应设计实施，独立核对升级兼容性 |

### 1.5 风险与回滚

截止时间缩短可能中断已执行的同步命令。停止接流后等待在途请求结束再回退版本及配置。更换吊销判定时保留既有消费位置，必要时按状态重建手册恢复。

### 1.6 验证方式

路由、OpenAPI、鉴权、缺口、同步等待和 SLI 回归。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0149-apigw-p2.md` | 本记录 |
| 新增 | `pkg/httpx/{clientip,clientip_test}.go` | 两个北向入口共用一份可信代理解析与客户端地址还原逻辑 |
| 新增 | `services/apigw/server/{data_plane_integration_test,register_revocation_test}.go` | 独立后端、同步等待、停机与缺口覆盖测试 |
| 修改 | `configs/apigw.yaml`、`services/apigw/conf/{conf,conf_test}.go` | 八个后端、请求截止时间与退出顺序校验 |
| 修改 | `pkg/httpx/{middleware,metrics_test}.go` | 匹配指定模板时仅跳过耗时直方图 |
| 修改 | `services/apigw/internal/data/{state_valkey,state_valkey_integration_test}.go` | 按原子字段读取租户同步水位 |
| 修改 | `services/apigw/internal/service/{aksk,aksk_test,ratelimit,ratelimit_test,helpers_test,idempotency_test}.go` | 统一客户端地址来源与中间件测试装配 |
| 修改 | `services/apigw/internal/service/{deadline,deadline_test,gateway,gateway_test,routes,routes_test}.go` | 在认证前按匹配结果收紧请求时限，拒绝占用 push 路径 |
| 修改 | `services/apigw/server/{backends,backends_test,http,wire,register_docs_test,register_docs_integration_test,server_integration_test}.go` | 后端服务、OpenAPI 与 SLI 对账、同步请求装配 |
| 修改 | `services/apigw/server/{register_revocation,register_revocation_integration_test}.go` | 按条目 TTL 与租户同步时刻提供两类消费覆盖时刻 |
| 修改 | `deploy/observability/prometheus/rules/{apigw.rules.yaml,tests/apigw.rules.test.yaml}`、`deploy/observability/{slo/apigw.yaml,grafana/dashboards/iot-apigw.json}` | 可用性预算只排除两条同步等待路由的 504 |
| 修改 | `docs/design/apigw.md`、`docs/ops/runbooks/apigw/iot-apigw-{availability-budget-burn,latency-budget-burn,revocation-epoch-reset,tenant-state-rebuild-failing}.md`、`docs/ops/runbooks/{apigw/state-table-recovery.md,mq/README.md}` | SLI、退出、缺口判定及按 subject 清除后的恢复 |
| 删除 | `services/apigw/internal/service/{clientip,clientip_test}.go` | 移至 `pkg/httpx`，不保留旧入口 |

### 2.2 与计划的偏差

四个新后端、脚本与调试共用一套登记表与校验，在本次修改合并。独立 gRPC 替身验证经网关转发的读写请求、权限拒绝与停机隔离。涉及平台专属的 processor 熔断与 data 死信操作时使用平台管理员，避免把这些操作授予租户管理员。未增加第三方依赖。

### 2.3 验证结果

- 在包含 P2 的 `pkg/mq`、网关、共享 HTTP 库与规则文件的隔离副本中，`services/apigw` 执行 `golangci-lint run --allow-parallel-runners ./...` 零告警，`go test -race -count=1 -shuffle=on -covermode=atomic -coverprofile="$TMPDIR/gw-unit.out" ./...` 通过，biz 覆盖 99.0%。172 条路由与 OpenAPI 一致，7 条记录规则和 1 个 SLO 选择器都只匹配两条同步等待路由。
- 同目录执行 `go test -race -count=1 -shuffle=on -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/gw-it.out" ./...` 通过。验证 command 阻塞 6 秒后 200、普通后端 504、幂等占位期间重复请求 409、停机后 20 秒返回结果，JetStream 挤出旧消息后按 Valkey 水位分别触发和跳过重建。
- `pkg` 执行 `golangci-lint run --allow-parallel-runners ./httpx` 与 `go test -race -count=1 -cover ./httpx` 通过，覆盖 97.4%。`go test -run='^$' -fuzz=FuzzClientIP -fuzztime=20s ./httpx` 与网关模块 `go test -run='^$' -fuzz=FuzzRouteTemplate -fuzztime=20s ./internal/service` 均通过。
- `docker run --rm --network none --cpus=1 -v "$PWD/deploy/observability/prometheus:/etc/prometheus:ro" --entrypoint /bin/promtool prom/prometheus:v3.16.0 test rules /etc/prometheus/rules/tests/apigw.rules.test.yaml` 通过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

Compose 依赖、退出宽限期和 Helm 网络策略见 0162、0163。真实服务联合验收见 0165，GW-P2-11 的在途请求资源和其他路由延迟在 command 压测期间核对。
