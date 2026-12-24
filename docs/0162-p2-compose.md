# 0162 本地数据面部署与联调

| 项目 | 内容 |
|---|---|
| 编号 | 0162 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/data-plane.md) 服务部署、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

在隔离的本地全栈运行 P2 服务。首次建流、建库与创建持久消费者成功后才能开始发布，避免尚无订阅的消息直接丢失。

### 1.2 范围

覆盖 Compose、镜像、开发证书与口令、依赖顺序、双接入节点、双脚本池及服务探针。Helm、完整观测验证、端到端和规模故障场景分别记录在 0163～0166。

### 1.3 方案要点

按依赖顺序接入数据面，分离凭据、脚本池和数据读写端点。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | Compose、镜像、密钥、启动和冒烟 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 加入 scheduler、command、data 迁移和 TDengine 初始化。单独校验既有凭据和重复初始化 |

### 1.5 风险与回滚

重点防范变更影响现有调用方。先在隔离环境验证，异常时关闭新增入口，回退对应应用与配置，保留已写入的数据，迁移只前滚。

### 1.6 验证方式

验证镜像、配置、启动就绪、迁移、授权和全栈回归。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0162-p2-compose.md` | 本记录 |
| 新增 | `deploy/compose/{init-mqtt,wait-data-consumers}.sh`、`scripts/mqtt-env-test.sh` | 独立服务端信任根、证书校验与写入前置检查 |
| 修改 | `deploy/compose/{docker-compose.yaml,.env.example,init-data-plane.sh,register-dev-secrets.sh,seed-device.sh,smoke.sh}` | 分角色装配、端口、凭据、环境校验与健康检查 |
| 修改 | `Makefile`、`scripts/{docker-build,data-plane-env-test}.sh` | 镜像列表、引导作业、端到端连接参数和分页密钥验证 |
| 修改 | `docs/ops/{container-images,local-environment}.md` | 启动顺序、端口、凭据、部署范围和故障定位 |

### 2.2 与计划的偏差

增加一次性作业 `data-consumers-ready`。writer 的 HTTP 就绪不依赖 TDengine，且命令写入和 schema 使用不同 leader。使用既有 nats-box 和 writer 身份，核对 DOMAIN 的物模型订阅和八个 EVENTS 分区的三个持久消费者。未增加运行时依赖。作业以自身截止时间控制退出，避免 BusyBox 的 timeout 作为容器入口时无法终止 PID 1。

实测 TDengine 的 HTTP 接口可早于 dnode 就绪，首次创建数据库有机会返回 `Out of dnodes`。健康检查改为查询 `ins_dnodes`，只在存在能分配 vnode 的就绪节点时放行初始化任务。

密钥扫描提示原健康检查在 curl 的参数中传入口令。改为由容器内的 shell 生成请求头，经标准输入交给 curl。口令仍从容器环境中读取。

processor 还需等待 device 和 command 首次就绪，避免在状态、应答与投递回执的消费者建立前发布。两台接入节点等待 processor，apigw 等待后端服务。device 就绪信号见 0177。

### 2.3 验证结果

- `scripts/mqtt-env-test.sh` 和 `scripts/data-plane-env-test.sh` 通过，覆盖域名与 IP、签发用途、重复运行、密钥不匹配、旧指纹保留、轮换时拒绝链接、分页密钥复用与无效输入。额外用命名管道分别替换已有环境文件、NATS 口令和分页密钥，确认读取之前拒绝且未改写其他凭据。
- 在隔离目录执行 `make env` 和 `docker compose --profile infra --profile demo --profile observability --profile tools config --quiet` 通过。独立项目启动 NATS 后按 `iotctl nats init` 初始化。先不创建任何消费者，再只缺 `EVENTS_7.data-writer-cmdlog`，两次 `docker compose run --rm -T --no-deps data-consumers-ready` 均在指定期限内拒绝放行。补齐后同一检查通过，测试容器、网络和卷已移除。
- 空数据卷执行 `docker compose --profile infra up -d --wait --wait-timeout 120 tdengine`，6 秒内通过新的节点就绪检查。已移除本次测试使用的容器和数据卷。
- `make build` 指定独立的 `BIN_DIR`，12 个服务、iotctl 和 simulator 共 14 个程序全部构建成功。以独立项目名、数据卷、端口和凭据构建 14 个 Compose 镜像。设备模拟器在宿主机运行，镜像包含 obsdemo。
- 空卷启动前用 `docker compose config --format json` 和 `ss -lntuH` 核对 105 条端口映射。预先构建镜像后执行 `make up UP_TIMEOUT=480`，193 秒后正常退出。通过 Compose 标签核对 33 个常驻容器均健康，14 个初始化容器均成功退出，随后一次性 s3-init 作业完成。
- 在两个独立的命令中先后执行 `make seed` 均成功。执行 `make smoke` 通过 21 项，`make verify-obs` 通过 15 项。两节点连接、命令、死信与脚本的业务结果见 0165。
- 用 `make down` 停止日常栈，保留 15 个数据卷。更新 processor 后执行 `make up UP_TIMEOUT=600`，127 秒内完成重建及启动。33 个常驻容器全部健康，14 个初始化容器正常退出。再次执行 `make seed` 成功，已有两台演示设备均被识别。重启后再次执行 `make smoke` 和 `make verify-obs`，21 项与 15 项检查分别全部通过。

- 更新健康检查后，提取相同的镜像、主机名、环境与探针，在独立内部网络执行 `docker compose up -d --wait --wait-timeout 120`。前两次用简化环境或纯十六进制口令启动失败，改用符合示例复杂度的随机口令后 `tdengine/tsdb:3.4.3.9` 就绪。通过 `docker exec` 重放容器实际健康检查，正确口令成功，另传随机错误口令失败，实际探针参数中不含口令值。验证后清理该项目。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

本机验收覆盖独立开发栈。升级现有环境时需保留原有密钥、身份、消息流和数据卷，生产环境还需落实读端隔离及独立节点授权。
