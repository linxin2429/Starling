# 0101 P2 connector-mqtt 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0101 |
| 日期 | 2026-12-22 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [connector 设计](design/connector.md)；[P2 数据面共享契约](design/data-plane.md)（第 5.1～5.3、5.7、5.8、6、7、8、9、11、12、15.6、16、17 节）与 [0100](0100-p2-data-plane-contracts.md)；[0109](0109-p2-dependent-adr-acceptance.md)、[0110](0110-p2-design-adrs.md)；[总体设计](architecture/platform-design.md) §2、§5.1、§5.5～§5.8、§6「connector」；[设备协议](protocol/device-protocol-v1.md) §2、§3、§4.7、§4.8、§10.1、§11、§14；ADR-0007、ADR-0008、ADR-0020、ADR-0023、[ADR-0032](adr/0032-apigw-delegation-read-audit.md)、ADR-0033、ADR-0035、ADR-0039、[ADR-0043](adr/0043-synchronous-audit-without-postgresql.md) |

## 一、计划

### 1.1 背景与目标

P2 数据面的共享契约已经冻结（0100）。connector 是设备数据进入平台的第一站，也是会话注册表的唯一写入方：上行提交点、会话 epoch、吊销、节点宕机回收、下行回执都由它实现，processor、command 以它的信封与注册表为前提。共享契约把以下内容留给 connector 设计：

- mochi 适配层、注册表与吊销水位的键布局和 Lua、对账与上线复核；
- 每节点的 NATS 凭据、UPLINK 可提交状态的判定参数、连接事件的恢复速率；
- X.509 证书绑定与 CRL 的缓存、吊销生效时限；
- `ConnectionTrace` 的聚合窗口、限流与黑名单、管理 API 的范围。

目标：

1. 完成 `docs/design/connector.md`，逐项标注 P2 实现与后移阶段，给出可直接开工的实现任务拆分与验收标准。
2. 冻结 connector 的北向 proto（`api/proto/iot/connector/v1/`）：会话查询与踢线，以及对应的错误原因。
3. 给出共享契约需要的修订与规范登记，随 [0116](0116-p2-contract-revision.md) 合入；随实现任务修改的共享配置与代码写在设计附录 C。

### 1.2 范围

- 做：
  - `docs/design/connector.md`：MQTT 3.1.1 / 5.0 接入（TCP、TLS、WS、WSS）、认证、ACL、会话注册表与 epoch、跨节点踢线与吊销、节点租约与回收者、上行提交点、下行与回执、限流与黑名单、PROXY protocol、优雅摘流、连接日志、管理 API、mochi fork 适配层。
  - `api/proto/iot/connector/v1/device_session_service.proto`、`errors.proto`，以及对应的生成代码与错误码文档。
- 不做：
  - 服务代码、共享库（T2）与部署配置，由设计第 19 节的任务与共享契约第 16 节的 T2 任务完成。
  - HTTP、CoAP、LwM2M、泛化 TCP / UDP 与云云对接（P6），动态注册、JITP、网关子设备（P4）；设计只给出扩展点与接手事项。
  - 共享契约、规范与其他服务设计的修改，随 [0116](0116-p2-contract-revision.md) 合入，本记录第 2.2 节列出位置。

### 1.3 方案要点

- 会话登记用一段 Lua 完成：核对代标记与吊销水位、生成 epoch、写入条目并返回旧会话；水位按（租户，设备）存键，与会话同 slot；代标记预先计算 16384 个短标签，每个 slot 一个。登记脚本不修改水位，过高的水位由单独的脚本下调并同时更换代标记。
- 吊销的兜底不依赖事件送达：设备由主动复核、租户由周期全量对账、证书由 CRL 周期复核，都在 5.5 分钟内断开；依赖不可用时顺延到恢复后的首次复核。
- 上线、下线事件由每节点的连接事件发布器保证「不丢、同一 ClientId 有序、限速」；UPLINK 可提交状态按分区维护，持续 5 s 没有提交成功或连接事件积压时在写注册表之前拒绝上线，更短的停顿由提交重试吸收。
- 节点 ID 每次启动重新生成，租约被回收后进程退出并以新 ID 重启；节点的租约键连续 15 s 可读且仍不存在时，回收者才写墓碑并回收，因此 Valkey 整体或单个分片中断后恢复不会误回收健康节点。
- 上行只经 `pkg/mq` 的异步发布接口，PUBACK 按接收顺序在 PubAck 之后写出；下行直接写目标连接，不经 mochi 的主题扇出。
- mochi 类型只出现在 `internal/service/mqtt/engine`；fork 在 ADR-0020 的必需补丁之外增加少量补丁，逐项说明用途。
- 管理 API 只提供单设备的会话查询与踢线；对象级授权经 device 核实；踢线在执行前后各同步发布一条审计（ADR-0043）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 connector 的设计；device、iam、product、apigw 需要登记调用方、公钥或后端 |
| API / proto | 新增 `iot.connector.v1.DeviceSessionService`（2 个方法、2 条路由）与 1 个错误原因；兼容新增 |
| 数据库 / 迁移 | 无 PostgreSQL；Valkey 键均在已授权的 `iot:sess:*`、`iot:node:*`、`iot:rl:connector:*` 前缀内 |
| 事件契约 | 不新增事件类型；新增审计 subject `audit.connector.device_session.disconnect_requested`、`audit.connector.device_session.disconnected` |
| 配置 / 部署 | 本次只给出配置项设计，不改配置文件 |

### 1.5 风险与回滚

- 管理 API 使 connector 增加对 device、iam 的调用与一项审计发布权，需要调整共享契约的授权表；不接受时可以单独去掉管理 API，数据面不受影响。
- 本次只新增文档与 proto，合入 main 之前撤销新增文件即可。合入之后 `buf breaking` 以 main 为基线，proto 的方法与字段只能按 API-132 废弃，不能删除；目前没有调用方。

### 1.6 验证方式

- proto：`buf lint`、`buf format`、`api-linter`、`errcodes`（reason 全局唯一）只对新增目录与临时输出执行。
- 登记、水位下调、对账三段 Lua：在 `valkey/valkey:8.1.11` 上逐分支执行，核对返回值、水位、代标记与计数器。
- 登记脚本不被 go-redis 自动重发：以不应答与断开连接的模拟服务端，在单机与 Cluster 两种模式下核对执行次数。
- mochi 适配：以 v2.7.9 原型核对 CONNECT 预校验与 `$SYS` 发布的处理方式，比较写出的字节与钩子调用。
- 每节点 NATS 凭据：在进程内 `nats-server` 2.15.2 上验证 scoped signing key 的权限模板，节点只能订阅自身 subject，不能发布 `iot.up.*.sim`。
- 文档：markdownlint 与 Mermaid 渲染校验通过。
- 重连口径：以 4 个节点、10 万连接模拟 60 s 均匀重连、单节点宕机与全部同时重连，核对第 12 节的完成时间。
- 逐项核对共享契约第 17.1 节 connector 一行、第 15.2 与 15.6 节的移交事项都有对应章节或接手记录。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0101-connector-mqtt-design.md` | 本记录 |
| 新增 | `docs/design/connector.md` | connector 服务设计：第 1～21 节，附录 A 遗留事项与接手，附录 B 共享文档中的对应规定，附录 C 随实现任务登记的共享配置与代码 |
| 新增 | `api/proto/iot/connector/v1/device_session_service.proto`、`errors.proto` | `DeviceSessionService` 的 2 个方法与 1 个错误原因 |
| 新增 | `api/gen/go/iot/connector/v1/**`、`api/gen/openapi/iot/connector/v1/**` | 由 `make proto` 生成 |
| 修改 | `docs/api/error-codes.md` | 由 `make proto` 生成，增加 `iot.connector.v1` 的 `DEVICE_SESSION_NOT_FOUND` |

### 2.2 与计划的偏差

计划范围没有变化。设计细化时对共享契约的修订与规范登记随 [0116](0116-p2-contract-revision.md) 合入，都不改变已冻结的 proto 字段、subject、ce-type 与消费者：

| 位置 | 修订 |
|---|---|
| 共享契约 §4.1、§4.3、§6.5、§8.1、§8.5、§11.1、§11.4、§15.1、§17.2 Q1 | P2 交付单设备的会话查询与踢线，登记所需的调用方、权限广播订阅与 `audit.connector.>` 发布权；节点列表与连接统计后移到 P5 |
| 共享契约 §5.1、§12.1、§12.5 | UPLINK 可提交状态按分区维护，持续 5 s 没有提交成功才拒绝准入；验签之后才按单设备与租户计连接频率 |
| 共享契约 §5.3 | 目标节点的租约键连续 15 s 可读且仍不存在才回收，回收前写墓碑；被回收的节点断开全部连接后以新 ID 重启；索引成员的清理与条目删除分开 |
| 共享契约 §5.8 | QoS1 广播占用连接的下行在途名额，名额已满的连接被跳过 |
| 共享契约 §9.1、§9.2、§16.3 | 确定吊销水位、代标记、踢线请求去重与租户状态的键布局；会话条目增加产品 ID `pid` |
| 共享契约 §16.1、§16.4、§16.5、§16.15 | `pkg/mq` 的异步发布超时；`pkg/downlink.Serve` 的并发；`pkg/deviceclient` 的读取选项、缓存判断与变更通知；mochi fork 的补丁范围 |
| 设备协议 §2.10、§3.1、§11.6、附录 A | 0x88 与 0x89 的划分、`$SYS` 发布按 ACL 拒绝处理、网关上行字节速率 2 MB/秒、验签失败的连接另行计数 |
| 总体设计 §5.5～§5.7、§8、§10；NATS 规范 §9、§13；观测规范 §2.3；CFG-61；SEC-55；iam、device、product、apigw 设计 | 与上述内容一致的登记 |

- 没有 PostgreSQL 的服务同步发布审计，由 [ADR-0043](adr/0043-synchronous-audit-without-postgresql.md) 规定，相关规范条款已随 [0110](0110-p2-design-adrs.md) 合入。
- 随实现任务修改的共享配置与代码写在设计附录 C。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| 四轮复核与逐条核实 | 依次为 39、11、8、6 条，全部核对并处理：两条只采纳一部分，没有整条拒绝的 |
| mochi v2.7.9 的 CONNECT 预校验与 `$SYS` 发布 | 以原型复现在 `OnConnect` 之前自行写 CONNACK 的全部场景，并验证在 `OnPacketRead` 中处理的方式；给 `$SYS` Topic 加前缀的做法在两个协议版本、三种 QoS 下验证 |
| 登记脚本不被 go-redis 自动重发 | go-redis v9.23.0：`max_retries = -1` 只在单机有效，Cluster 下网络错误仍执行 4 次；覆盖 `NoRetry()` 的命令在两种模式下都只执行一次，且跟随 MOVED |
| 重连口径 | 4 个节点、10 万连接模拟：60 s 内均匀重连 61 s，单节点宕机 70 s，全部同时重连 113 s；回源名额使完成时间增加不到 1 s |
| proto | `buf lint`、`buf format`、`api-linter` 通过；reason 与全部 `errors.proto` 没有重复 |
| 文档 | markdownlint 0 项；10 个 Mermaid 图渲染通过 |
| 契约接手事项 | 共享契约 §15.2、§15.6、§17.1 分配给 connector 的事项在设计中都有对应章节，后移的事项见设计附录 A |
| `make ci` 的全部检查项 | 2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描 |

第 1.6 节的另外两项没有留下实测记录，不计为已验证：三段 Lua 在 Valkey 上的逐分支执行由 C2 的集成测试覆盖；每节点 NATS 凭据的权限模板由设计第 17 节「集成」一行的 JWT 模式用例覆盖。

### 2.4 遗留问题与后续事项

- **待确认**：
  - 网关上行字节速率取 2 MB/秒，协议 §11.6 与附录 A 已按此写入（设计第 20 节 Q1，协议负责人）。
  - 生产是否开放 1883 与 8083 明文端口，默认关闭（Q3，仓库所有者）。
- **后续阶段**：多节点共享 TLS 会话票据密钥（Q2，P5）；设计附录 A 的 CN-N-1～CN-N-7。
- **前提**：X.509 设备上线之前，pki 须把签发材料从就绪检查中分离（pki 设计第 15 节）。
- **剩余风险**：
  - 容量与恢复时限来自估算与模拟，由 C11 压测后回写设计第 12 节。
  - Valkey 丢失写入后、下一轮对账完成之前节点宕机，个别设备可能停留在线（共享契约 §17.2 Q3）。
  - connector 的 signing key 泄露时可以冒充其他 connector 节点；上限以内的伪造租户版本会盖住真实状态，直到按告警的 runbook 处理（设计第 14 节）。
