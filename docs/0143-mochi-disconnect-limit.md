# 0143 限制断开报文的写入时间

| 项目 | 内容 |
|---|---|
| 编号 | 0143 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 7、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

MQTT 5 客户端需要得知报文过大与心跳超时原因，慢连接不得无限阻塞服务端发起的断开。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单。不引入新的依赖或服务间契约。

### 1.3 方案要点

在读循环异常退出时按协议发送原因码，区分读报文和写响应的超时，并在引擎自行断开连接之前设置一秒保护定时器。服务端及监听器包的启动、关闭和接管回归按监听器状态、实际报文和断开钩子协调，覆盖 Serve、ServeAll、Close 与 CloseAll。对断开时间和四种存储钩子的发送时间分别按操作区间和实际输入校验，避免跨秒误判。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

防止读写互锁和重复关闭。回退时保留接入层限时关闭保护。

### 1.6 验证方式

真实管道核对 0x95、0x8D、响应写超时和慢读端超时，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

成功建立 MQTT 5 连接后的读循环把超大报文和心跳超时分别映射为 DISCONNECT 0x95、0x8D，保留原因供接入层处理。由引擎发起断开时，在尝试获取连接写锁之前启动一秒计时器，超时关闭底层连接，解除已有写操作的阻塞。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0143-mochi-disconnect-limit.md` | 本记录 |
| 新增 | `third_party/mochi-mqtt/disconnect_test.go` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/{README.md,clients.go,clients_test.go,server.go,server_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/listeners/{http_healthcheck_test.go,http_sysinfo_test.go,listeners_test.go,mock_test.go,net_test.go,tcp_test.go,unixsock_test.go,websocket_test.go}` | 等待监听器就绪和关闭，移除固定等待 |
| 修改 | `third_party/mochi-mqtt/hooks/storage/{badger/badger_test.go,bolt/bolt_test.go,pebble/pebble_test.go,redis/redis_test.go}` | 精确校验保存的发送时间 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

上游在同一个读循环中返回读取错误和写响应错误，先区分两条路径，避免将 PINGRESP 写超时误报为心跳超时。上游同时刷新网络读写期限，心跳超时后写期限也已到期。为断开报文单独刷新一次写期限，并在有其他报文排队时也立即刷出 DISCONNECT，避免原因码滞留在缓冲区。

全量测试中还复现了上游 TestServerClose 固定等待 1 ms 时监听器未就绪的问题，改为按状态等待，并保留管道的关闭与实际字节断言。接管测试曾在启动第二条连接后才取得旧连接指针，偶发取到新连接。改为先读首个 CONNACK，固定旧连接在读循环中的位置，使用断开钩子明确两条连接的清理顺序，且只改写协议样本副本。监听器包同样遇到 Serve 固定等待 1 ms 后读取状态失败，改为在模拟监听器就绪、真实套接字接受连接或 HTTP 端口可用后再关闭，并等待相应协程退出。

多种存储钩子的回归把读回的发送时间和读取时的系统时间比较，写入跨秒时会误判。Bolt、Badger、Pebble 和 Redis 现在使用明确的输入时刻精确比较。断开时间应落在调用起止之间。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=3 -run '^Test(ReadClientDisconnectReason|ReadClientWriteTimeout|DisconnectWhileWriteBlocked)$' .` 通过。使用 net.Pipe 核对超大报文、等待固定头和等待报文体超时的断开字节与关闭原因，核对响应写入失败时的原始错误，并验证慢读端占用连接写锁时能退出。
- `go test -race -count=50 -run '^Test(ServerServe|ServerServeFromConfig|ServerClose|EstablishConnectionInheritExistingTrueTakeover)$' .` 通过。叠加后续补丁的预览在 fork 根包执行 `go test -race -count=3 .` 通过。
- `go test -race -shuffle=on -count=50 -timeout=3m ./listeners` 通过，覆盖 Serve、ServeAll、Close、CloseAll、TCP、Unix、WebSocket 和 HTTP 监听器的启动与关闭。
- `go test -race -count=20 -run '^Test(OnQosPublishThenQOSComplete|ServerProcessPacketDisconnect|ClientStop)$' . ./hooks/storage/{badger,bolt,pebble,redis}` 通过，精确核对四个后端的发送时间及实际断开时间范围。
- `go test -race -shuffle=on -count=3 -timeout=180s ./...` 在 0143 版本的全部 fork 包通过。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 93.55%（要求 ≥ 80%，变更语句行 29/31，基线 main）。

### 2.4 遗留问题与后续事项

MQTT 3.1.1 的服务端断开行为由 0144 单独覆盖。按本地提交约定，未对外推送或提交上游 PR。
