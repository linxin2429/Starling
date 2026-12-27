# 0191 压测环境的高流量依赖绕过 docker-proxy

| 项目 | 内容 |
|---|---|
| 编号 | 0191 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P2 阶段验收](0184-p2-acceptance.md) 步骤 5、[设备 SDK 与模拟器设计](design/device-sdk.md) 第 18 节、[压测手册](ops/load-test.md) |

## 一、计划

### 1.1 背景与目标

2026-12-25 22:14 开始的首轮 10 万连接基线未通过。10 万设备全部在线，稳态 3 分钟时 UPLINK 积压 129 万条，整机 CPU 用满，人工停止。

接入节点使用宿主网络，经 `127.0.0.1` 上的映射端口访问 Valkey、NATS 与 device。Docker 对回环地址的访问由用户态进程 `docker-proxy` 逐连接转发。停止前的 20 秒平均值中，转发 Valkey 端口的 `docker-proxy` 占 3.51 核，其中内核态 3.48 核。停止发压后升到 5.64 核，超过任何业务进程，处理器消化积压的速度只有约 3300 条/秒。

同一时段该端口每秒新建约 600 个连接，代理内有 7500 余个半关闭连接并持续增加。过程为：CPU 接近用满时接入节点访问 Valkey 超时，客户端关闭连接后重建，代理保留半关闭连接并消耗更多 CPU，访问继续超时。

`docker-proxy` 在过载之后才大量占用 CPU，它放大并维持了过载，过载的起因需在去除这一因素后另行测量。生产部署中接入节点与依赖之间没有这一进程。目标是让压测环境不受它影响。

### 1.2 范围

- 做：四个接入节点访问 NATS、Valkey、device，以及推送专项的宿主网络副本访问 NATS，改走内核 NAT。
- 不做：不修改 Docker 守护进程配置，不调整业务服务的超时与连接池。iam、product、pki 流量小，OTLP 端口没有认证，继续只映射到回环。

### 1.3 方案要点

- 上述依赖在回环映射之外，增加绑定到 `IOT_LOAD_GATEWAY`（Docker 网桥网关）的同号端口。宿主进程访问非回环的本机地址时，由 iptables 规则直接转发到容器。
- 接入节点的依赖地址改用 `IOT_LOAD_GATEWAY`。该变量由 `environment.sh` 识别并校验为私网或回环地址，管理端口已使用同一地址。未设置时取 `127.0.0.1`，与原有行为一致。
- 本机的压测工具与故障代理继续使用回环端口。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务、API、数据库、事件契约 | 无 |
| 配置 / 部署 | 只涉及压测叠加文件。压测期间本机的其他容器可经网关访问 NATS、Valkey 与 device 端口，三者均要求认证 |

### 1.5 风险与回滚

网关地址只在本机可达。回滚本提交并重新执行 `make load-up` 即可。

### 1.6 验证方式

- 单元测试核对端口映射与接入节点的依赖地址；分别展开设置与未设置网关的 Compose 配置。
- 启动压测环境，确认接入节点的连接直达容器地址，比较积压消化时的进程 CPU。
- 重新执行 10 万连接基线。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0191-load-bypass-docker-proxy.md` | 本记录 |
| 修改 | `deploy/compose/docker-compose.load.yaml` | NATS、Valkey、device 增加网关端口，接入节点改用网关地址 |
| 修改 | `test/load/push/host.yaml` | 推送专项的 NATS 地址改用网关 |
| 修改 | `test/load/pipeline/environment_test.go` | 核对端口映射与依赖地址 |
| 修改 | `docs/design/device-sdk.md`、`docs/ops/load-test.md` | 更新依赖地址与端口说明 |

### 2.2 与计划的偏差

去除 `docker-proxy` 的影响后，10 万连接基线仍未通过，过载的起因是整机 CPU 不足，后续见 [0184](0184-p2-acceptance.md) 步骤 5。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| `go test -race -run 'Test(Cluster\|ConnectorAuth\|Environment)' ./load/pipeline`（`test` 目录，`GOWORK=off`） | 通过 |
| `docker compose config`，设置与未设置 `IOT_LOAD_GATEWAY` | 均有效。未设置时端口与地址和原来相同，没有重复映射 |
| `make load-up` | 47 个常驻容器健康，接入节点与 NATS、Valkey 的连接均指向网关地址 |
| 10 万连接、过载状态下 20 秒平均 CPU | 修改前 `docker-proxy` 占 3.51 核。修改后各轮均低于 0.05 核 |
| `make ci BASE=feat/p2` | 通过 |

### 2.4 遗留问题与后续事项

无。
