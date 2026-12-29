# script-runner 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/script`（部署单元 script-runner，每个池一组副本，`script serve`；内部子命令 `script worker` 由服务进程启动，不单独部署；没有数据库，不提供 `migrate`） |
| 负责人 | script-runner 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 待评审 |
| 日期 | 2026-12-23 |
| 实施阶段 | P2「核心数据链路」；第 3 节逐项标注后移项的承接阶段 |
| 关联 ADR | [ADR-0012 脚本执行隔离](../adr/0012-script-runner-isolation.md)、[ADR-0042 脚本在受限的执行子进程中运行](../adr/0042-script-execution-subprocess.md)（补充 ADR-0012 约定 3、4 的实现方式）、[ADR-0048 提前送入同批脚本输入](../adr/0048-pipelined-script-inputs.md)（部分取代 ADR-0042 约定 4）、[ADR-0014](../adr/0014-alink-style-device-protocol.md)（类 Alink 协议）、[ADR-0024](../adr/0024-go-directive-1-27-3.md)（Go 版本）、[ADR-0027](../adr/0027-internal-principal-token-keys.md)（服务身份调用）。索引见 [ADR 索引](../adr/README.md) |
| 关联改动记录 | [0106 P2 script-runner 设计与契约](../0106-script-runner-design.md)；ADR-0042 见 [0110](../0110-p2-design-adrs.md)；实现记录见第 19 节 |
| 上游设计 | [P2 数据面共享契约](data-plane.md) §5.9、§5.10、§8.1、§8.3、§8.4、§11.4、§12.5、§12.7、§13、§16.8、§17.1（下文称「数据面契约」）；[总体设计](../architecture/platform-design.md) §2、§5.11、§6「script」；[设备协议](../protocol/device-protocol-v1.md) §4.5、§4.10、§10.2、§10.3；[product 设计](product.md) 附录 A P-N-10 |

跨服务契约（方法、消息、错误、调用方行为、验收口径）以数据面契约与 `api/proto/iot/script/v1` 为准，本文只引用。

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §7 为已发布规则和试跑设置隔离的 script-runner 池、方法、权限与容量。规则执行进程不装载租户脚本。

## 1. 背景

- **业务场景**：数据格式为「透传 / 自定义」的产品，设备上报二进制报文，由租户在产品下编写的 JavaScript 解析脚本转换为标准 JSON；平台的应答与下行指令再由脚本编码为二进制（协议 §10.3）。自定义 Topic 也可以经脚本转换为 JSON（协议 §10.2）。租户编辑脚本时需要用样例报文调试运行。
- **问题**：租户脚本是不可信代码。平台使用的 JS 引擎 goja 是纯 Go 实现，没有内存上限。`Interrupt` 只在字节码指令之间检查，一次原生函数调用期间不生效。实测结果（第 4.3 节）表明，一行合法的 JavaScript 就可以让原生函数在 8 秒后仍不返回，或在一次调用中分配数 GiB。单靠进程内的超时中断，不能保证单次执行 50 ms 的上限，也不能保证其他租户不受影响。
- **与其他服务的关系**：processor 与 command 经 `pkg/scriptclient` 调用本服务的批量接口，product 调用草稿运行接口；产品池只向 product 读取已发布的产品脚本，规则池只向 rule 读取已发布的规则节点。本服务不访问 NATS、Valkey、数据库，也不保存脚本。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 实现冻结的四个内部方法：批量解码、编码、转换与草稿运行 | 三个批量方法各覆盖全部逐条状态与全部整批错误；输出与输入同序、`id` 原样回填；批内 `id` 重复返回 `INVALID_ARGUMENT` |
| G2 | 时间有上限：单条 50 ms，整批 1.5 s，对原生函数与源码编译同样有效 | 第 4.3 节实测表中的每个向量，单次执行或编译都在 100 ms 时限内得到结果（计时误差 10 ms，子进程得不到 CPU 时最迟 250 ms）；256 条死循环输入在 1.5 s 内返回，调用方没有得到 `DEADLINE_EXCEEDED` |
| G3 | 内存有上限：失控分配不使服务进程退出 | 每个超大分配向量重复执行 20 次后，服务进程 PID 不变，容器内存不超过限额；触发的条目返回 `STATUS_EXCEPTION`（达到内存上限）或 `STATUS_TIMEOUT`（先到 100 ms 时限），同批其余条目的结果正确；子进程退出原因没有 `crash` |
| G4 | 租户隔离：租户 A 的脚本失控时，同一副本的租户 B 不受影响（ADR-0012、ADR-0042、数据面契约 §12.7） | A 分别执行死循环、不可中断的原生函数、灾难性回溯正则、超大分配，B 在同一池：B 的成功率 100%，P99 增量 < 50 ms，A 的消息得到 6801 / 6802，UPLINK 无积压，调用方的按池熔断不打开，池进程退出次数为 0 |
| G5 | 熔断隔离与告警：持续失控的脚本版本被快速拒绝并自动恢复 | 连续 5 次资源类失败后返回 `SCRIPT_CIRCUIT_OPEN`；30 s 后以单条输入探测；同一租户另一产品使用相同版本号时不受影响；触发 `IotScriptCircuitOpen` |
| G6 | 沙箱只暴露白名单内建函数（SEC-81） | 运行时全局名称集合与第 5.3 节的清单逐一相等；`eval`、`Function` 及经原型取得的函数构造器都不可用；没有文件、网络、进程、定时器能力，编译源码也不打开任何文件 |
| G7 | 脚本按（租户, 产品, 版本）获取并缓存 | 并发首次请求只回源一次；product 不可用时，已缓存的脚本照常执行，未缓存的返回 `UNAVAILABLE`；源码摘要不符时不编译 |
| G8 | 草稿运行不影响数据面 | 草稿使用独立的每租户并发 1；失控草稿只终止执行子进程，不改变已发布版本的熔断状态 |
| G9 | 接入与运维：两个池的 compose 部署、指标、告警、看板、SLO、runbook | 经 `sdk/device-go` 接入的设备走通透传上行、应答、下行与自定义 Topic 转换；告警规则测试通过；越权矩阵覆盖四个方法 × 全部调用方 |
| G10 | 合规脚本不因平台负载得到 6801 / 6802 | P2 基线 30 分钟内，`iot_script_exec_failures_total` 中 `timeout` 与 `batch_budget`、`iot_script_rejections_total`、`iot_script_circuit_open_total` 的增量都为 0；单租户独占脚本流量、池从不可用恢复且只有一个副本就绪时，`tenant_busy` 的增量为 0（适用的单条耗时见第 6.3 节）；多个慢租户同时追赶积压时允许出现 `tenant_busy`，积压不超过转存上限时，消息仍全部处理成功 |

## 3. 范围与非目标

### 3.1 职责的阶段归属

| 职责（总体设计 §6「script」、ADR-0012） | 归属 | 说明 |
|---|---|---|
| decode / encode / transform 批量执行 | **P2 实现** | 第 6.1、6.2 节 |
| 草稿脚本运行（调试与发布前编译检查） | **P2 实现**执行侧；北向接口由 product 的 P2 修订提供（P-N-10） | 第 6.5 节 |
| 内建函数加固、时间 / 内存 / 大小限制 | **P2 实现** | 第 5.2～5.4、6.2 节 |
| 按租户分池 | **P2 实现**：池是部署概念，每个池一组副本；路由在 `pkg/scriptclient`（T2-8） | 第 4.2 节 |
| 每租户并发上限、服务端熔断与告警 | **P2 实现** | 第 6.3、7.1 节 |
| 大客户专属池 | **P2 支持**配置（`pkg/scriptclient` 的专属表 + 一组独立副本）；开通流程 **P5** | S-N-3 |
| 数据转发（rule）的转换脚本 | **P3**：规则脚本不属于产品，需要新的脚本来源与引用方式 | S-N-1 |
| 泛化 TCP / UDP 的拆包与协议插件 | **P6** | S-N-2 |
| 生产容量校准、HPA 阈值、故障演练 | **P5** | S-N-3 |

### 3.2 非目标

| 能力 | 处理 | 理由 |
|---|---|---|
| 脚本的存储、版本、发布与北向管理 | 归 product | 数据面契约 §8.4；本服务没有持久数据 |
| 调用方侧的池熔断与租户熔断、消息转存与重试 | 归 `pkg/scriptclient`、processor、command | 数据面契约 §5.9、§8.3 |
| 解码结果的物模型校验、`method` 分派 | 归 processor | 本服务只保证输出是合法的 JSON 对象或数组 |
| 向脚本提供网络、文件、定时器、跨消息状态 | 不做 | SEC-81；跨消息状态会使结果依赖批次划分与副本 |
| 服务端熔断的管理接口 | 不做：熔断 30 s 后自动探测，状态随副本重启清空；需要长期屏蔽时使用调用方服务的管理入口 | 数据面契约 §8.3 |
| 规则表达式（expr-lang） | 不经过本服务 | ADR-0012 约定 6 |

## 4. 架构

### 4.1 架构图

```mermaid
flowchart LR
  subgraph callers["调用方（pkg/scriptclient 按租户哈希选池）"]
    PROC["processor<br/>DecodeRaw · EncodeRaw · TransformPayload"]
    CMD["command<br/>EncodeRaw"]
    PRD["product<br/>RunDraftScript"]
  end
  subgraph pool["script-runner 池 p0 的一个副本（池 p1 结构相同）"]
    direction TB
    SRV["service 传输层<br/>InternalService"]
    BIZ["biz 领域层<br/>批执行 · 准入与租户配额 · 熔断 · 结果判定"]
    DATA["data 数据层<br/>脚本源码缓存 · 执行子进程管理"]
    W1["执行子进程 1<br/>script worker（goja）"]
    W2["执行子进程 2…4"]
    SRV --> BIZ
    DATA --> BIZ
    DATA -->|"管道：加载、逐条执行"| W1
    DATA --> W2
  end
  PSRC["product InternalService<br/>ResolveProductScript"]
  PROC -->|"gRPC，服务令牌"| SRV
  CMD --> SRV
  PRD --> SRV
  DATA -->|"缓存未命中时回源"| PSRC
```

| 组件 | 职责 | 部署单元 / 副本 | 备注 |
|---|---|---|---|
| service | proto 与领域对象转换；批内 `id` 唯一与 JSON 输入检查；错误的英文模板 | 每池 ≥ 2 个副本 | 认证、调用方白名单、字段校验由 `pkg/grpcx` 与 `pkg/authz` 完成 |
| biz | 批执行编排、准入与租户配额、熔断、逐条结果判定与失败分类 | 同上 | 不依赖 goja、grpc、proto |
| data | 源码缓存与回源；执行子进程的启动、通信、超时终止与更换；子进程内的 goja 运行时 | 同上 | goja 只在 `internal/data/sandbox` 引用 |

### 4.2 隔离层次

| 层次 | 隔离单位 | 手段 | 失控时的影响范围 |
|---|---|---|---|
| 1 执行 | 单次编译或执行 | 执行子进程：goja `Interrupt` 50 ms、父进程 100 ms 强制终止、`RLIMIT_DATA` 256 MiB | 该条输入（编译时为该批）失败，更换一个子进程 |
| 2 副本 | 租户；租户 × 产品 × 脚本版本 | 4 个执行槽位中，每租户至多同时占用 2 个，最后一个空闲槽位留给没有批在执行的租户；每租户的等待批数与请求字节有上限；服务端熔断 | 该租户排队或被拒绝，其他租户使用剩余槽位与准入额度 |
| 3 池 | 按租户哈希的一组租户 | 独立的 Deployment，独立的 CPU、内存与故障域；调用方侧熔断与 SCRIPT_RETRY 转存（数据面契约 §5.9、§8.3） | 服务进程自身故障只影响该池的租户 |

- 池名满足 `^[a-z0-9][a-z0-9-]{0,31}$`，P2 为 `p0`、`p1`。副本以配置 `pool.name` 得知自己的池名，只用作指标标签；请求是否属于本池不在服务端判断，误路由不影响正确性。
- 增减池或调整专属表时，租户换到新池只会使缓存重新加载。池名同时是 SCRIPT_RETRY 的 subject 与 durable 名称，移除一个池的步骤见第 18 节。

### 4.3 关键设计决策

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | goja 在受限的执行子进程中运行（ADR-0042）。服务进程启动 `exec.slots`（默认 4）个子进程，每个同一时刻只执行一条输入 | 见下方实测。原生函数不可中断、不可限制内存，只有进程边界能做到「到时必停、超限必退」，并把失败归到确切的脚本版本，使 ADR-0012 约定 4 要求的「OOM 时按租户 × 脚本熔断」可以在服务端实现。子进程数量固定，与租户数无关，不同于 ADR-0012 否决的「每个租户一个进程」 |
| D2 | 每条输入使用新的 goja 运行时，重新执行脚本顶层代码 | 结果只取决于脚本版本与输入，与批次划分、重投、副本无关，满足 LAY-43「按内容幂等」；租户之间、消息之间没有残留状态。实测开销约 0.1 ms / 条 |
| D3 | 内建函数用白名单：列出全局对象的自有属性，删除清单以外的全部名称。名称由 goja 的版本决定，子进程启动时列出一次，每个新运行时按结果删除 | goja 升级新增的内建函数默认不可用，须评审后加入清单 |
| D4 | 不逐个包装原生函数来限制参数 | `Array.prototype`、字符串、正则、JSON 的大多数原生函数都可以构造出长时间运行或超大分配的调用，逐个包装无法证明完整；D1 已对全部原生函数给出统一上限 |
| D5 | 平台原因造成批中断时整批返回 `UNAVAILABLE`，不返回部分结果 | 逐条状态都是设备可见的最终结果（6801 / 6802），平台故障不能写成设备错误；脚本没有副作用，整批重做结果相同 |
| D6 | 资源类失败与普通失败分开熔断，阈值不同 | 超时与内存失控消耗资源，连续 5 次即隔离；异常开销很小，个别设备上报坏报文会让脚本抛出异常，阈值过低会使同产品的正常设备被一并拒绝 |
| D7 | 契约规定的上限（50 ms、1.5 s、256 KiB、128 KiB、256 条）是代码常量，配置只开放容量与熔断参数 | 上限是协议与调用方超时的一部分，单方面调整会破坏契约 |
| D8 | 时限到期时先核对子进程的 CPU 时间，没有用满限额就继续等待，最迟 250 ms | 只按墙钟判断时，容器被限流或宿主繁忙会把正常脚本判为超时，已确认的数据以 6802 丢失，连续几次还会打开熔断。实测见下文 |
| D9 | 为执行保留「条数（最多按 16 条计）× 50 ms + 150 ms」的预算，保留不住就不开始执行，返回平台侧或租户侧的整批错误 | 回源与排队不压缩执行时间。执行开始后预算仍不够时，按 CPU 时间区分脚本自身耗时与 CPU 争用，只有前者返回逐条超时（D5、第 6.1 节） |

设计阶段在 WSL2（16 核）用 goja `v0.0.0-20261107161106-d6eaa50db8bc` 实测。子进程设 `RLIMIT_DATA` 256 MiB、`GOMEMLIMIT` 192 MiB、`GOMAXPROCS` 2，按第 6.2 节的时限终止：

| 向量 | 进程内（只用 `Interrupt`） | 子进程 |
|---|---|---|
| `while(true){}` | 50 ms 中断 | 54 ms 内中断 |
| `async` 函数中的微任务死循环、字符串倍增 | 50～59 ms 中断 | 未测 |
| 循环内分配数组、分配并写入 1 MiB 缓冲区 | 50～59 ms 中断，期间分配 60～132 MiB | 正常中断，RSS ≤ 111 MiB |
| `var a=[]; a.length=4294967295; a.forEach(f)` | 8 s 后仍未返回 | 102 ms 时终止 |
| 灾难性回溯正则 `/^(a+)+$/` | 8 s 后仍未返回 | 101 ms 时终止 |
| `Array.prototype.indexOf.call({length:3e8},1)`、带反向引用的 `/^(a+)+\1$/` | 8 s 后仍未返回 | 可由 SIGKILL 终止 |
| 共享引用嵌套 24 层后 `JSON.stringify`、`String()` | 6～7 s，累计分配 2～7 GiB | 未测 |
| `"x".repeat(536870000)`、`new ArrayBuffer(1073741824)`、`new Array(50000000).fill(0)` | 0.3～8 s，进程内存 0.5～4.5 GiB | 前两项 15 ms 内达到内存上限退出，第三项 105 ms 时终止 |
| `"x".padStart(400000000,"ab")`、`"x".repeat(20000000).split("")` | 未测 | 110 ms 内达到内存上限退出或被终止 |
| 编译期展开：16 KiB 的 `x=1+1+…`、从不调用的 `7n**300000000n`、1000 个 `/\W/i`、30 个 `/(?:a\|bc\|\W){999}/i`、1 万层嵌套分组的正则 | 0.2 s 至 10 s 以上，`Interrupt` 不生效 | 101～109 ms 时终止 |
| 13 万层括号嵌套的源码 | 约 20 ms 返回语法错误（解析器深度上限 5000） | 未测 |

达到内存上限时，标准错误的首行每次可能不同，已观察到：

- `fatal error: runtime: out of memory`、`fatal error: runtime: cannot allocate memory`、`fatal error: out of memory allocating heap arena metadata`；
- `SIGSEGV: segmentation violation`：Go 运行时在分配失败后访问空指针，`split` 向量约一半的退出是这种形式。

D8 的依据：在限额 2 核、另有 6 个死循环进程的容器中，4 个子进程执行 2 万次典型解码。只按墙钟 50 ms 中断时误判 37 次（0.19%），核对 CPU 时间后为 0 次，单次往返最长 80 ms。

| 开销项 | 实测 |
|---|---|
| 新建运行时并应用白名单 | 48 µs |
| 54 字节报文的典型解码（新运行时、执行顶层代码、解码、序列化） | 72 µs（只删除全局名称），计入完整白名单约 0.1 ms；经子进程管道往返约 190 µs |
| 编译 4 / 32 / 128 KiB 源码 | 0.3 / 2.5 / 9.7 ms；普通源码的编译结果约为源码的 14 倍。常量在编译时求值并保存在结果中，因此含 `1n<<1000000000n` 的 81 字节源码在 60 ms 内通过编译，结果却占 119 MiB |
| 前一批留下的 `VmData` 对后续执行的影响（与 pki 服务体积相当的二进制） | 新子进程约 80 MiB。不超过 128 MiB 时，随后分配 100 MiB 的脚本（一次分配，或分配并保留 100 个 1 MiB 缓冲区）执行约 750 次，没有一次因内存退出；编译缓存留有上述 119 MiB 的结果时，后一种脚本 20 次全部退出 |
| 与 pki 服务体积相当的二进制的启动时间 | P50 33 ms，最大 67 ms |
| 另有 2 个子进程停在不可中断的原生函数中时，正常子进程的逐条往返 P99 | 16 核下由 0.5 ms 升至 1.7 ms；限制为 2 核时由 0.5 ms 升至 4.8 ms |
| SIGKILL 到子进程回收完成 | 1～21 ms |

这些数值是参数选择的依据。实现任务 S2 的集成测试在受限子进程中覆盖表中全部向量（含未测项），S7 的压测复核开销与隔离效果。

## 5. 领域模型

### 5.1 概念

| 概念 | 说明 |
|---|---|
| 脚本版本 `Key` | （租户, 产品, 版本），已发布且不可变；缓存、熔断与日志的粒度 |
| 脚本源码 `Source` | product 返回的源码与 SHA-256；每个产品一份脚本，含三个入口函数 |
| 入口函数 `Function` | `rawDataToProtocol`、`protocolToRawData`、`transformPayload` |
| 批 `Batch` | 同一脚本版本、同一入口函数的 1～256 条输入，串行执行 |
| 执行槽位 | 一个执行子进程；一批在执行期间占用一个槽位 |
| 执行会话 `Session` | 一批占用槽位期间与子进程的交互；子进程被终止时，会话等待补充的新子进程并重新加载脚本 |
| 资源类失败 | 编译或单条执行超时、超出内存上限、子进程异常退出 |
| 普通失败 | 脚本异常、输出不合法、单条输出过大 |

### 5.2 脚本运行环境

运行环境是对租户的约定，product 的脚本编辑页与协议 §10.3 引用本节。

| 入口函数 | 参数 | 返回值 |
|---|---|---|
| `rawDataToProtocol(bytes)` | `bytes`：`Uint8Array`，可能为空 | 经 `JSON.stringify` 序列化后为 JSON 对象或数组的值 |
| `protocolToRawData(json)` | `json`：由 `JSON.parse` 得到的对象 | `Uint8Array`、`ArrayBuffer`，或元素都是 0～255 整数的数组 |
| `transformPayload(topic, bytes)` | `topic`：字符串；`bytes`：`Uint8Array` | 同 `rawDataToProtocol` |

- 入口函数可以用函数声明、`var`、`let` 或 `const` 定义在脚本顶层。取入口时在同一运行时执行一段固定的取值代码，因为 `let` / `const` 不是全局对象的属性。
- 每条输入都重新执行脚本顶层代码，再调用入口函数；顶层代码、入口函数与返回值序列化合计 50 ms。全局变量不在消息之间保留。
- 语法为 goja 支持的 ECMAScript（ES6 为主，含箭头函数、`class`、解构、生成器）。没有模块加载（`require`、`import`）。
- 入口函数不能是 `async`：返回 Promise 时结果为 `STATUS_OUTPUT_INVALID`。
- 时区固定为 UTC。`Date` 与 `Math.random` 可用，但结果不可重复；消息重投时脚本会再次执行，因此不应用 `Date.now()` 生成属性时间。省略时间时平台使用接收时间（协议 §4.6）。
- JSON 中超出 ±(2^53 − 1) 的整数会损失精度；`long` 类型的大整数用十进制字符串（协议 §4.10），脚本可用 `DataView.getBigInt64` 读取后以 `String()` 转换。
- `bytes` 是类型化数组：`bytes.map(f)` 的结果仍是 `Uint8Array`，需要普通数组方法时先用 `Array.from(bytes)`。
- 调用栈深度上限 1000 层，超出时抛出异常。
- 源码编译也有时限（第 5.4 节）。常量表达式与正则字面量在编译时求值，数千项的常量加法、大整数幂、含大量重复的正则会超时，无论所在函数是否被调用。

### 5.3 内建函数白名单

| 类别 | 内容 |
|---|---|
| 保留 | `Object`、`Array`、`String`、`Number`、`Boolean`、`Symbol`、`BigInt`、`Math`、`JSON`、`Date`、`RegExp`、`Map`、`Set`、`Error` 及其标准子类、`ArrayBuffer`、`DataView`、全部类型化数组、`parseInt`、`parseFloat`、`isNaN`、`isFinite`、`encodeURI`、`encodeURIComponent`、`decodeURI`、`decodeURIComponent`、`NaN`、`Infinity`、`undefined` |
| 平台提供 | `console` 的 `log`、`info`、`warn`、`error`、`debug`，都不产生输出，使带调试语句的脚本可以运行 |
| 删除 | 全局对象上不在前两行的全部名称。按当前 goja 版本为 `eval`、`Function`、`Promise`、`Proxy`、`Reflect`、`WeakMap`、`WeakSet`、`Iterator`、`GoError`、`globalThis`、`escape`、`unescape` |
| 删除（经原型可达） | 普通函数、生成器函数、异步函数三个原型上的 `constructor` 属性，使 `(function(){}).constructor("…")` 不能动态编译代码 |

- goja 不向脚本提供文件、网络、进程与定时器接口，平台只额外注入 `console`。
- goja 的解析器默认会处理源码末行的 `//# sourceMappingURL=`，在编译期读取其中的本地文件路径。因此租户源码只经 `goja.Parse(name, src, parser.WithDisableSourceMaps)` 与 `goja.CompileAST` 编译，不使用会按默认选项解析的 `goja.Compile`、`RunString` 与 `RunScript`。
- 删除动态编译能力后，源码大小上限与错误位置才有意义。

### 5.4 固定上限

| 上限 | 取值 | 来源与执行位置 |
|---|---|---|
| 单条执行 | 50 ms | 协议 §10.3；子进程内 `Interrupt` |
| 单条强制终止 | 100 ms | 本设计 D1；父进程等待单条结果的时限，超出即终止子进程 |
| 编译 | 已发布版本 100 ms，草稿 50 ms | 本设计；父进程等待加载结果的时限，超出即终止子进程。128 KiB 普通源码实测 10～17 ms；草稿减半，使通过发布前检查的脚本在运行时留有余量 |
| 时限到期而 CPU 时间未用满 | 延长，最迟 250 ms，且不超过整批预算 | 本设计 D8；CPU 限额为执行 50 ms、编译同其时限 |
| 子进程启动 | 5 s | 本设计；父进程等待 READY 的时限，批内另受剩余预算限制。实测最大 67 ms，留出 CPU 争用的余量 |
| 整批预算 `B` | min(1.5 s, 调用剩余 deadline × 75%) | 数据面契约 §8.3；从请求进入 handler 起算 |
| 执行预算 `E` | min(条数, 16) × 50 ms + 150 ms | 本设计 D9；150 ms 覆盖一次编译与最后一条的强制终止余量。准备阶段（回源、排队）最多使用 `B − E` |
| 输入条数 / 单条大小 / 请求总大小 | 256 条 / 256 KiB / 4 MiB | proto 校验与 gRPC 接收上限 |
| 单条输出 | 256 KiB | 协议 §10.3；子进程与父进程都检查 |
| 整批输出 | 16 MiB | 本设计；proto 允许的 256 条合计可达 64 MiB。超出后到达的结果记为 `STATUS_OUTPUT_TOO_LARGE`；`pkg/scriptclient` 每次最多 16 条、输入合计 3.5 MiB，不会触及 |
| 源码 | 128 KiB | SEC-62；proto 校验，回源结果再次检查 |
| 错误说明 | 256 字节 | 数据面契约 §8.3 |

### 5.5 结果判定

| 情形 | 逐条状态 / 整批错误 | 熔断计数 | 指标 `reason` |
|---|---|---|---|
| 正常返回，输出合法 | `STATUS_OK` | 成功 | — |
| 脚本抛出异常（含顶层代码、`toJSON`、调用栈过深） | `STATUS_EXCEPTION` | 普通失败 | `exception` |
| 50 ms 中断，或到时限强制终止 | `STATUS_TIMEOUT` | 资源类失败 | `timeout` |
| 执行中子进程因内存上限退出 | `STATUS_EXCEPTION` | 资源类失败 | `memory` |
| 执行中子进程因其他原因退出 | `STATUS_EXCEPTION` | 资源类失败 | `crash` |
| 解码与转换：返回 Promise，或 `JSON.stringify` 的结果为 `undefined`、不是 JSON 对象或数组（例如返回 `Date`、包装对象、函数）；编码：返回值不是第 5.2 节的字节类型 | `STATUS_OUTPUT_INVALID` | 普通失败 | `output_invalid` |
| 单条输出超过 256 KiB | `STATUS_OUTPUT_TOO_LARGE` | 普通失败 | `output_too_large` |
| 整批输出超过 16 MiB | `STATUS_OUTPUT_TOO_LARGE` | 不计 | `batch_output` |
| 脚本自身耗时用完整批预算，条目未执行 | `STATUS_TIMEOUT` | 不计 | `batch_budget` |
| CPU 争用用完整批预算（归因见第 6.1 节） | `UNAVAILABLE` | 不计 | — |
| 语法错误、源码超过 128 KiB，或缺少被调用的入口函数 | 已发布版本：`SCRIPT_COMPILE_FAILED`；草稿：`STATUS_COMPILE_ERROR` | 不计 | — |
| 编译超时，或编译中子进程因内存上限或其他原因退出 | 同上 | 已发布版本：资源类失败，整批计 1 次 | — |

- 语法错误在加载时发现；缺少入口函数在执行第一条输入时发现，因为入口由顶层代码定义。两者都使整批返回同一错误。
- 缺少入口函数不计入熔断：熔断键不区分入口函数，只实现了解码的脚本不能因应答编码失败而影响解码。
- 编译失败属于脚本版本，不返回 `UNAVAILABLE`，否则一个租户的脚本就能使调用方打开整池的熔断。超时与异常退出计入熔断，连续 5 次后不再为它占用槽位；不缓存失败结果，偶发的争用经探测恢复。
- `error_message` 只由平台生成的固定文字、标准错误类型名与行列号组成，例如「脚本异常 TypeError（12:5）」「语法错误（3:9）」「编译超时」「超出内存上限」「超出整批时间预算，未执行」。脚本抛出的消息文本不返回也不写日志，因为它可以包含源码或报文内容；非标准的错误类型名一律写为 `Error`。

## 6. 关键流程

### 6.1 批执行

```mermaid
sequenceDiagram
  autonumber
  participant C as processor / command
  participant S as service
  participant B as biz
  participant D as data
  participant PR as product
  participant W as 执行子进程
  C->>S: DecodeRaw（ScriptRef，1～256 条）
  S->>S: 令牌、调用方白名单、字段校验、批内 id 唯一
  S->>B: Execute(key, fn, inputs)
  B->>B: 熔断打开则返回 SCRIPT_CIRCUIT_OPEN
  B->>B: 准入（租户与副本的批数、请求字节数）
  B->>D: Load(key)
  alt 源码未缓存
    D->>PR: ResolveProductScript（singleflight，1 s）
    PR-->>D: 源码、source_sha256
    D->>D: 核对版本、大小与摘要，写入缓存
  end
  B->>B: 等待执行槽位
  B->>B: 复核熔断，半开时取得探测名额
  B->>W: 加载脚本（子进程按脚本版本缓存编译结果）
  loop 每条输入，剩余预算 ≥ 100 ms
    B->>W: 执行一条
    W-->>B: 状态、输出、耗时、错误位置
    B->>B: 判定结果，更新熔断计数
  end
  B-->>S: 逐条结果
  S-->>C: DecodeRawResponse（与输入同序）
```

```mermaid
flowchart TD
  A["请求到达，计算整批预算 B 与执行预算 E"] --> V{"id 唯一、JSON 输入合法"}
  V -->|否| E1["INVALID_ARGUMENT"]
  V -->|是| C{"熔断状态"}
  C -->|打开| E2["SCRIPT_CIRCUIT_OPEN"]
  C -->|关闭或半开| Q1{"租户准入"}
  Q1 -->|超出| E5["SCRIPT_TENANT_BUSY"]
  Q1 -->|通过| Q{"副本准入，且 B 不小于 E"}
  Q -->|否| E3["UNAVAILABLE"]
  Q -->|是| L{"在 B − E 内取得源码"}
  L -->|不存在| E4["SCRIPT_NOT_FOUND"]
  L -->|摘要或版本不符| E7["INTERNAL"]
  L -->|product 不可用或超时| E3
  L -->|成功| P{"在 B − E 内取得执行槽位"}
  P -->|到期，等待期间租户自己的批在执行| E5
  P -->|到期，其他情况| E3
  P -->|取得| H{"等待期间熔断已打开，或半开的探测名额已被占用"}
  H -->|是| E2
  H -->|否| K{"加载脚本"}
  K -->|编译失败| E6["SCRIPT_COMPILE_FAILED"]
  K -->|子进程不能启动，或 CPU 争用用完预算| E3
  K -->|成功| R{"逐条执行"}
  R -->|缺少入口函数| E6
  R -->|子进程不能启动，或 CPU 争用用完预算| E3
  R -->|执行完或提前结束| O{"熔断打开且没有成功结果"}
  O -->|是| E2
  O -->|否| G["返回逐条结果"]
```

- **预算划分**：开始加载时至少剩余 `E`，没有 CPU 争用时，每条在 50 ms 内完成的脚本 16 条以内一定执行完。`pkg/scriptclient` 每次最多发出 16 条，剩余时间容不下执行预算时不发出（数据面契约 §16.8）。
- **停止条件**：剩余预算不足 100 ms（单条强制终止时限）时不再开始新的条目，整批不会超出 `B`。
- **预算用完的归因**：D8 允许 CPU 争用时单条的墙钟时间超过 50 ms，因此合规的批也可能用完预算。平台原因整批返回 `UNAVAILABLE`、丢弃已有结果，由调用方重做；脚本自身的原因保留已有结果，未执行的条目返回 `STATUS_TIMEOUT` 并注明未执行。判断规则：
  - 进行中的编译或执行因整批预算用完而终止，还没有用满 CPU 限额：开始时至少剩余 100 ms，用不满只能是争用，属于平台原因。
  - 有 `m` 条没有开始执行：设 `R` 为开始加载时的剩余预算，`U` 为本批的有效耗时。每次编译与执行计入墙钟与 CPU 时间中较小的一个，正常返回的不超过其 CPU 限额，子进程自行退出时计墙钟；每次更换子进程计实际耗时，最多 100 ms。`U + m × 50 ms + 50 ms ≤ R` 时，没有争用本可执行完，属于平台原因；否则是脚本自身的原因。16 条以内、没有条目超时也没有更换子进程的批，`U` 不超过 100 ms 加已执行条数 × 50 ms，总是满足该式，不会因争用得到 6802。
- **提前结束**：执行中熔断打开且批内没有成功结果时，立即返回 `SCRIPT_CIRCUIT_OPEN` 并释放槽位，一批死循环输入约 250 ms 即结束。已有成功结果时继续执行到结束或预算用完，成功的结果不丢弃。
- **半开探测**：探测名额在取得槽位之后、加载脚本之前取得，排队或回源失败的批不占用名额。探测包含加载与第一条输入，返回值按第 7.1 节的判定表，不按流程图中的加载与执行分支。
- **调用方取消**：每条输入开始前检查 context，已取消则停止执行并释放槽位与探测名额。

### 6.2 加载、执行与子进程终止

```mermaid
sequenceDiagram
  autonumber
  participant X as 会话（父进程）
  participant W as 子进程
  participant N as 新子进程
  X->>W: LOAD（可选的脚本版本、源码），等待时限 100 ms
  alt 编译成功
    W-->>X: LOADED（成功）
  else 语法错误
    W-->>X: LOADED（失败，行列号）
  else 编译超时或子进程退出
    X->>W: 到时限则 SIGKILL 并回收
    X->>X: 整批编译失败，计 1 次资源类失败
  end
  X->>W: RUN（入口函数、topic、数据），每条等待时限 100 ms；前一条成功后，同批后续输入一次送入
  W->>W: 新建运行时、应用白名单、执行顶层代码与入口函数
  alt 50 ms 内完成
    W-->>X: RESULT（OK 或异常，含位置）
  else 字节码执行超过 50 ms
    W->>W: Interrupt 中断
    W-->>X: RESULT（TIMEOUT）
  else 原生函数不返回
    X->>W: 到时限，SIGKILL 并回收
    X->>X: 该条记为 TIMEOUT
    X->>N: 启动、加载脚本，继续下一条
  else 超出内存上限
    W--xX: 进程退出，管道 EOF
    X->>X: 判为 memory 或 crash，该条记为 EXCEPTION
    X->>N: 启动、加载脚本，继续下一条
  end
```

- **启动**：父进程启动可执行文件自身（`os.Executable()`）的子命令 `worker --memory-limit-bytes=<worker.memory_limit_bytes>`。环境变量只传 `TZ=UTC`、`GOMAXPROCS=2`、`GOMEMLIMIT`（内存上限的 3/4）、`GOGC=400` 与 `GOTRACEBACK=none`，不继承服务进程的环境；除标准输入、标准输出与标准错误外不继承文件描述符。每条输入新建运行时会分配约 150 KiB，默认的 `GOGC` 使很小的堆约每 20 条就回收一轮；提高后堆的上界仍由 `GOMEMLIMIT` 控制。
- 子命令入口以 `setrlimit(RLIMIT_DATA)` 设定数据段的软、硬**内存上限**，同时收紧 `RLIMIT_AS`。后者取「启动时 `VmSize` 加配置的内存上限」与继承的软上限中较小者。Go 启动时已预留大块地址空间，第二道限制约束启动后的额外映射。设置成功后才进入 `sandbox` 的主循环 `Serve(r, w)` 并发送 READY，失败时退出，父进程报告子进程启动失败。
- **通信**：父子进程经标准输入输出管道交换帧，帧格式为「类型 1 字节、长度 4 字节、内容」。帧类型为 READY、LOAD、LOADED、RUN、RESULT，每个 LOAD 与 RUN 按次序各得到一个响应。长度超过该类型上限的帧按子进程异常处理。READY 携带构建版本，与父进程不同则拒绝使用。
- **提前送入（ADR-0048）**：一批中的一条输入成功后，父进程把随后的输入一次写入管道，最多 16 条、共 64 KiB，子进程做完一条立即开始下一条。用完后再重复一次「先送一条，成功后送入其余」。子进程的读协程把输入放进容量为 16 的队列，始终能发现管道关闭。CPU 繁忙时每次唤醒进程都要排队，减少往返使整批耗时接近脚本自身的 CPU 时间。批次在结果取完之前结束时，子进程不交给下一批，直接更换。
- **等待标准输入**：子进程经 Go 运行时的轮询器等待标准输入，不停留在阻塞的 `read` 系统调用中：Go 1.26 起后者可能使 GC 一直等不到该线程占有的 P，整个子进程停住（golang/go#81759）。
- **时限（D8）**：子进程的 50 ms 定时器到期时，读取本进程自该条开始的 CPU 时间，不足 50 ms 则按差额重新计时，用满后才 `Interrupt`。父进程的时限到期时读取子进程的 CPU 时间（`clock_gettime`，按 pid 取得的进程时钟），执行不足 50 ms、编译不足其时限时继续等待，总计最迟 250 ms。终止之前先检查响应是否已经写入管道，已写入时最多再等 100 ms 由读协程取走，父进程的繁忙不算作脚本超时。到 250 ms 仍未返回的按超时处理，不返回 `UNAVAILABLE`：宿主繁忙时失控脚本也必须计入熔断。整批预算先用完时提前终止，原因按第 6.1 节判断。LOADED 与 RESULT 帧携带本次的墙钟与 CPU 时间。
- **归因**：同一时刻只有一次编译或一条输入在执行，结果按次序返回，第一条没有结果的输入就是正在执行的输入。子进程退出或超时只由它承担，退出前已经写出的结果仍然有效；排在后面的输入还没有执行，在新的子进程上重新送入。父进程从取回上一条结果起计算当前一条的时限。
- **退出原因**：由父进程终止的记为 `timeout`。其余异常退出中，标准错误首行含 `out of memory` 或 `cannot allocate memory`，或以 `SIGSEGV: segmentation violation` 开头的记为 `memory`，其他记为 `crash`。goja 与本服务代码的空指针错误输出为 `panic: runtime error: …`，不会与 `SIGSEGV` 混淆，前提是以 `CGO_ENABLED=0` 构建。升级 Go 或 goja 时重跑第 17 节的沙箱集成测试核对这组文本。
- **执行中更换**：重新加载同一脚本。重新加载失败时，已有结果保留，其余条目返回 `STATUS_EXCEPTION`（注明编译失败），计 1 次资源类失败。剩余预算不足 100 ms 时不再等待新子进程，按第 6.1 节结束本批。
- **批末更换**：一批结束时，父进程读取 `/proc/<pid>/status` 的 `VmData`，超过内存上限的一半（默认 128 MiB）就正常结束该子进程并更换，使下一个租户的脚本总能分配约 100 MiB。内核以 `VmData` 判断是否超出 `RLIMIT_DATA`，它包含垃圾、碎片与编译缓存，Go 释放内存后也不减小；按存活堆或 RSS 判断会漏掉这些占用。典型脚本不会触发：编译缓存占用 14 MiB 时持续执行典型解码，实测不超过 112 MiB；持续解码 64 KiB 的报文时偶尔触发，只使槽位空缺一次启动的时间。
- **更换期间的名额**：批末的更换在返回结果之后进行。批末更换，或批中终止后没有等到新子进程就结束时，槽位与该租户的执行数都保留到新子进程就绪或首次启动失败，反复触发更换的租户不能因此占用更多槽位。
- **槽位补充**：子进程都由 `executor` 的后台任务启动，任务随服务退出。槽位空缺时（批中终止、批末更换、空闲时异常退出、启动失败）立即启动，不依赖有请求到达；失败后按 100 ms 起翻倍、上限 5 s 的间隔重试，空缺期间不参与分配。
- **启动失败**：不能启动、5 s 内没有 READY 或版本不符属于平台故障，正在等待它的批返回 `UNAVAILABLE`（D5）。连续 3 次启动失败时就绪检查失败，任一次成功即清零并恢复就绪；服务进程不因此退出，持续失败由 `IotScriptWorkerStartFailing` 提示。
- **父进程退出**：子进程由独立的 goroutine 读取管道，读到 EOF 立即退出，正在执行原生函数时同样有效。

### 6.3 准入、租户配额与执行槽位

| 关卡 | 范围 | 默认上限 | 超出时 | 理由 |
|---|---|---|---|---|
| 租户准入 | 每租户每副本已接受、未完成的批 | 34 批（2 批执行、32 批等待），且请求数据合计 48 MiB | `SCRIPT_TENANT_BUSY`，`retry_after_ms` 500 | 一个租户不能占满副本的准入额度，也不计入按池熔断 |
| 副本准入 | 副本内已接受、未完成的批 | 256 批，且请求数据合计 128 MiB | `UNAVAILABLE`，`retry_after_ms` 1000 | 限制服务进程内存；属于平台容量，由调用方转存重试 |
| 执行槽位 | 副本 | 4 个，每租户同时占用不超过 2 个，最后一个空闲槽位只分给没有批在执行的租户 | 等待；准备时间 `B − E` 用完时见下文 | 慢租户占满自己的执行数时，其他租户仍能立即取得槽位 |

- 前两项在请求进入时检查，先租户后副本，都在回源之前，因为请求数据此时已占用内存。
- **分配次序**：有空闲槽位时，在符合上述限制的等待批中，先选当前执行批数最少的租户，相同时按到达先后。
- **多个租户同时追赶积压**时，若已有至少两个租户在执行，且其中一个占用多个槽位，最后一个空闲槽位还要求申请者只有这一批在途。例如 A 占两槽、B 占一槽时，积压多批的 C 仍在队列中，单批的 D 可以先执行。A 释放一槽或 C 只剩一批时重新判断。此限制避免 A、B、C 三个积压租户占满所有槽位，代价是 C 的首批可能多等一次释放。
- **等待到期**：排队期间，该租户至少有一批在执行的累计时间超过准备时间的一半，说明它一直占有执行名额，返回 `SCRIPT_TENANT_BUSY`；其他情况（没有分到槽位，或时间主要用于回源）属于平台原因，返回 `UNAVAILABLE`。两种情况下脚本都没有执行，调用方都延后处理；区别是 `UNAVAILABLE` 计入按池熔断，持续出现会暂停整个池。
- 三个关卡都用有界计数与等待，不启动后台 goroutine；等待受 context 与预算约束。

分配次序的依据是一次仿真：两个租户以单条 45 ms、每批 16 条、各 4 个在途调用持续占满一个副本，其余 50 个租户合计每秒 20 批，每批 16 条、单条 1.2 ms。

| 规则 | 其余租户等待到期的比例 | 等待 P99 |
|---|---|---|
| 先到先得 | 53% | 547 ms |
| 按执行批数，不保留槽位 | 9% | 544 ms |
| 按执行批数，保留最后一个空闲槽位（采用） | 0 | 57 ms |

同时持续占满名额的慢租户达到 4 个时，4 个槽位都被占用，其余租户仍会等待到期，由 `IotScriptOverloaded` 提示增加副本或把慢租户迁入专属池。

**配额的余量**：`pkg/scriptclient` 限制每个调用方进程对每个租户最多 2 个在途调用（数据面契约 §8.3）。等不到这一名额的调用与得到 `SCRIPT_TENANT_BUSY` 的调用脚本都没有执行，同属「租户过载」，由调用方延后处理：`processor-uplink` 转存 SCRIPT_RETRY，此后 30 秒不再为该租户调用脚本；`processor-script-{pool}` 退避重试；超出转存上限或用完投递次数时才应答 6801（数据面契约 §5.9，[processor 设计](processor.md) §6.8）。

单租户的正常负载与积压恢复不应触发它。`round_robin` 按连接轮转，不区分租户，因此按该租户的全部在途调用 `N` 都落在同一副本核算，与就绪的副本数无关。没有其他租户占用槽位时，每次 16 条、单条耗时 `t`，最后一个调用等待 (⌈N ÷ 2⌉ − 1) × 16t，不超过准备时间 550 ms 即可：

| processor 副本 | `N` | 不触发的单条耗时 |
|---|---|---|
| 2（P2） | 4 | ≤ 34 ms |
| 4 | 8 | ≤ 11 ms |

- 其他租户同时占用槽位时，本租户可能只分到一个槽位，不触发的耗时更低。仿真中，两个租户各有 4 个在途调用、单条 20 ms、共用一个副本时，约 15% 的调用得到 `SCRIPT_TENANT_BUSY`。
- command 的 `EncodeRaw` 每次一条，每个进程最多增加 2 个在途调用，每轮等待只增加一条的耗时。
- 字节上限覆盖 4 个 processor 进程 × 2 个调用 × 4 MiB（单次请求的接收上限）= 32 MiB，加上 command 的单条调用。
- 触发即告警，处置为优化脚本、增加副本、提高配额或迁入专属池。

### 6.4 脚本获取与缓存

| 缓存 | 位置 | 键 → 值 | 上限 | 失效 |
|---|---|---|---|---|
| 源码 | 服务进程 | 脚本版本 → 源码与摘要 | 4096 条且合计 64 MiB，LRU | 不过期；版本不可变（数据面契约 §8.4） |
| 回源的确定失败 | 服务进程 | 脚本版本 → 不存在、内容不符或超过源码上限 | 1024 条 | 10 s |
| 编译结果（只含已发布版本） | 每个执行子进程 | 脚本版本 → `goja.Program` | 256 条且源码合计 1 MiB，LRU。普通脚本合计约 14 MiB；源码大小不能限制常量求值产生的大结果（第 4.3 节），由批末更换清除（第 6.2 节） | 随子进程更换清空 |

- 回源经 `pkg/productclient` 的 `ResolveProductScript`（T2-6），以本服务身份调用，超时 1 s。同一脚本版本的并发未命中由 singleflight 合并；回源使用独立的 context，单个调用方取消或准备时间用完不影响回源完成并写入缓存。
- 回源结果的映射：

| product 的结果 | 本服务的结果 |
|---|---|
| `PRODUCT_NOT_FOUND`、`PRODUCT_SCRIPT_NOT_FOUND` | `SCRIPT_NOT_FOUND`，缓存 10 s |
| 返回的版本与请求不同，或 SHA-256 与 `source_sha256` 不符 | `INTERNAL`，metadata `cause=source_mismatch`，记 ERROR 日志，不编译，缓存 10 s。重试不会成功，调用方据该 metadata 识别，不转存、不计入按池熔断（数据面契约 §8.3） |
| 源码超过 128 KiB | `SCRIPT_COMPILE_FAILED`，缓存 10 s |
| `UNAVAILABLE`、超时、`PERMISSION_DENIED`、`UNIMPLEMENTED` 及其他错误 | `UNAVAILABLE`，`retry_after_ms` 2000，不缓存 |

- LOAD 帧携带源码与可选的脚本版本。带脚本版本时，子进程按它命中已编译的结果；草稿不带，子进程只编译，不查询也不写入编译缓存。每批都发送源码，省去父子进程之间的缓存协商：源码通常为几 KiB。
- 编译失败与缺少入口不缓存：语法错误的判定只需一次编译，且发布前检查使已发布版本很少出现；编译超时由熔断隔离（第 5.5 节）。
- 本服务不订阅产品变更：调用方从 `ProductConfig.script_version` 得到新版本号后，以新的键请求。

### 6.5 草稿运行

```mermaid
sequenceDiagram
  autonumber
  participant P as product
  participant S as script-runner（租户所在池）
  participant W as 执行子进程
  P->>S: RunDraftScript（租户、产品、源码、入口函数、一条输入）
  S->>S: 该租户的草稿并发已满则返回 SCRIPT_TENANT_BUSY
  S->>S: 准入并等待执行槽位（同第 6.3 节）
  S->>W: LOAD（草稿源码，不带脚本版本），等待时限 50 ms
  alt 语法错误、编译超时或子进程退出
    W-->>S: LOADED（失败，行列号），或终止子进程
    S-->>P: STATUS_COMPILE_ERROR
  else 编译成功
    S->>W: RUN
    W-->>S: RESULT（含已定义的入口）
    S-->>P: 逐条状态、输出或错误位置、耗时、已定义的入口
  end
```

- 每租户每副本同时只运行 1 个草稿，不排队；同时计入该租户的执行数，草稿不能增加租户可占用的槽位。
- 不回源、不读写缓存与熔断状态。草稿失败是编辑过程中的正常情况，只计 `iot_script_draft_runs_total`。
- **已定义的入口**：子进程执行完顶层代码后，检查三个入口名是否为函数，结果随 RESULT 帧返回，填入 `implemented_functions`（按枚举值升序）。它与请求的入口是否存在、执行结果如何无关；源码不能编译、顶层代码抛出异常或超时、执行子进程被终止时为空。
- **发布前检查**：product 不解析脚本，以空报文调用一次 `RunDraftScript`，只按 `implemented_functions` 判断脚本能否加载、实现了哪些入口（product 设计第 6.7 节）。逐条状态不参与判断：入口对空报文抛出异常与顶层代码抛出异常的状态相同。哪些入口必须实现由 product 决定。
- `duration` 为执行子进程测得的单条执行时间，不含排队与编译；product 经 `pkg/scriptclient.RunDraft` 取得它，用于提示耗时过长的脚本。

### 6.6 启动与退出

- 启动：加载配置 → 创建 product 客户端 → 启动全部执行子进程并等待 READY → 监听 gRPC → 就绪。任一子进程不能启动或不能设置内存上限时，进程以错误退出。
- 退出：就绪置否 → 等待摘流 5 s → gRPC 优雅停止（在途批最多 1.5 s）→ 关闭子进程的输入管道，1 s 内未退出的强制终止。
- 滚动发布时在途请求执行完成，客户端收到 GOAWAY 后连接其他副本。

## 7. 状态机

### 7.1 服务端熔断

键为脚本版本，状态保存在副本内存中。每个键一个 `gobreaker` 实例，两类失败分别计数，任一条件满足即打开，并记录打开原因：

| 失败类别 | 计入的结果 | 打开条件 |
|---|---|---|
| 资源类 | `timeout`、`memory`、`crash`，以及第 5.5 节的编译超时与编译中退出 | 连续 5 次，或 60 s 内至少 20 次计数且占比 ≥ 50% |
| 普通 | `exception`、`output_invalid`、`output_too_large` | 60 s 内连续 100 次且没有一次成功 |

```mermaid
stateDiagram-v2
  state "关闭" as Closed
  state "打开" as Open
  state "半开" as HalfOpen
  [*] --> Closed
  Closed --> Open: 达到打开条件
  Open --> HalfOpen: 30 s 后有批取得槽位
  HalfOpen --> Closed: 探测通过
  HalfOpen --> Open: 探测失败
  HalfOpen --> HalfOpen: 未判定，归还名额
```

探测为一个批的加载与第一条输入，同一时刻只有一个批取得名额，其他批返回 `SCRIPT_CIRCUIT_OPEN`。结果按下表处理：

| 探测结果 | 因资源类失败打开 | 因普通失败打开 |
|---|---|---|
| `STATUS_OK` | 关闭，继续执行其余条目 | 关闭，继续执行其余条目 |
| 普通失败 | 关闭，继续执行其余条目：脚本不再消耗资源，之后按普通失败重新计数 | 重新打开，整批返回 `SCRIPT_CIRCUIT_OPEN` |
| 资源类失败 | 重新打开，整批返回 `SCRIPT_CIRCUIT_OPEN` | 重新打开并改记为资源类，整批返回 `SCRIPT_CIRCUIT_OPEN` |
| 未判定：语法错误、缺少入口函数 | 保持半开并归还名额，整批返回 `SCRIPT_COMPILE_FAILED` | 同左 |
| 未判定：平台故障、调用方取消 | 保持半开并归还名额，整批返回 `UNAVAILABLE` 或取消 | 同左 |

| 迁移 | 副作用 |
|---|---|
| 关闭 → 打开、半开 → 打开 | `iot_script_circuit_open_total` 加 1；WARN 日志含租户、产品、版本、打开原因与失败原因 |
| 半开 → 关闭 | INFO 日志 |

- **计数规则**：资源类失败的「连续」被任何其他已执行的结果打断；普通失败的「连续」只被 `STATUS_OK` 打断。未执行的条目、未判定的结果与平台故障都不计数，用 gobreaker 的 `IsExcluded` 表达，它在半开时归还名额。加载与第一条输入合为一次计数。
- **生命周期**：只在一个键首次失败时创建实例，关闭状态下 10 分钟没有失败即删除；键数上限 10000，超出时先删除处于关闭状态、最久未失败的键。
- `retry_after_ms` 为距离半开的剩余毫秒数，由状态变化时刻加 30 s 计算。
- 各副本独立计数，重启后从零开始。按默认配置，同一键连续第 5 个计入的资源类失败使熔断打开。G5 在加载前复核新批能否开始，排队期间打开也要拒绝。已经通过复核的批按第 6.1 节收尾，已有成功的批仍可继续执行。统计资源消耗时要计入这些批的后续失败。
- 与调用方侧租户熔断的分工：服务端熔断处理服务进程能够观察到的失败；调用方侧熔断处理服务进程在执行期间退出的情况（数据面契约 §8.3）。脚本失控只终止执行子进程，因此后者只在平台缺陷或容器内存耗尽时才会触发。

#### TLA+ 模型

[ScriptBreaker](tla/rule/ScriptBreaker.tla) 对同一副本、同一脚本、两个槽各执行单条批，检查 58 个状态。打开后拒绝普通新批，半开同时最多一次探测。验收时先连续失败 4 次，让两个槽都通过复核，再依次返回失败。核对第 5 次打开、新批被拒绝、第 6 次来自在途批。[单槽对照](tla/rule/README.md#熔断阈值与实际资源失败次数)的 24 个状态只在受限条件下满足最多 5 次物理失败。模型未计算多条批、滚动占比或键淘汰时的失败上界。

[TestCircuitInflightAndProbe](../../services/script/internal/biz/breaker_test.go) 在批执行入口控制两个槽的返回顺序。第五次失败后，已排队的批在加载前被拒绝，新到的批也被拒绝。第六次失败计入执行损耗，熔断只打开一次。冷却后让第一个探测占住槽位，第二个探测必须被拒绝，首个探测成功后普通请求可再次执行。探测失败和未判定时的处理由同文件的 `TestProbes` 覆盖。

### 7.2 执行子进程

```mermaid
stateDiagram-v2
  state "启动中" as Starting
  state "空闲" as Idle
  state "执行中" as Busy
  state "已退出" as Exited
  [*] --> Starting
  Starting --> Idle: READY
  Starting --> Exited: 启动失败
  Idle --> Busy: 批取得槽位
  Busy --> Idle: 批结束
  Busy --> Exited: 编译或执行中强制终止、内存上限或异常退出，或批末 VmData 超过阈值
  Idle --> Exited: 异常退出，或服务退出
  Exited --> Starting: 后台任务补充，启动失败后按退避
```

| 退出原因 `reason` | 含义（判定规则见第 6.2 节） | 是否告警 |
|---|---|---|
| `timeout` | 编译或原生函数到时限不返回，父进程终止 | 经熔断告警 |
| `memory` | 达到 `RLIMIT_DATA` | 经熔断告警 |
| `crash` | 其他非正常退出，可能是 goja 或本服务的缺陷 | `IotScriptWorkerCrash` |
| `recycle` | 批末 `VmData` 超过阈值，正常更换 | 否 |

## 8. 数据模型

本服务没有持久数据：不使用 PostgreSQL、TDengine、Valkey 与对象存储，没有迁移。内存中的状态见第 6.4 节的缓存与第 7.1 节的熔断，都可以在重启后重建。

## 9. API

### 9.1 内部方法

`iot.script.v1.InternalService`（`api/proto/iot/script/v1/internal_service.proto`），全部为 `internal: true`、仅 SERVICE 主体、不声明 HTTP 映射，apigw 不注册。字段、校验规则与错误以 proto 为准。

| RPC | 权限码 | 调用方白名单 | 调用超时 | 幂等 |
|---|---|---|---|---|
| `DecodeRaw` | `script:rawData:decode` | processor | 2 s，不重试 | 无副作用，结果由脚本版本与输入决定（使用 `Date`、`Math.random` 的脚本除外） |
| `EncodeRaw` | `script:rawData:encode` | processor、command | 2 s，不重试 | 同上 |
| `TransformPayload` | `script:payload:transform` | processor | 2 s，不重试 | 同上 |
| `RunDraftScript` | `script:draftScript:run` | product | 5 s，不重试 | 同上 |

proto 之外由 service 层执行的检查（返回 `INVALID_ARGUMENT`，metadata `field.*`）：批内 `inputs[].id` 重复；`EncodeRaw` 与以 `FUNCTION_PROTOCOL_TO_RAW` 运行的草稿，输入不是合法的 JSON 对象。

### 9.2 错误原因

| reason | code | 返回条件 | 中文默认消息 | 英文模板（ERR-41） |
|---|---|---|---|---|
| `SCRIPT_NOT_FOUND` | `NOT_FOUND` | 第 6.4 节 | 脚本版本不存在或未发布 | `Script version {version} is not found or not published` |
| `SCRIPT_COMPILE_FAILED` | `FAILED_PRECONDITION` | 语法错误、超过源码上限、缺少入口函数；编译超时、超出内存上限或子进程退出 | 脚本版本无法编译 | `Script version {version} cannot be compiled` |
| `SCRIPT_CIRCUIT_OPEN` | `FAILED_PRECONDITION` | 第 7.1 节 | 脚本连续失败，已暂时隔离 | `Script version {version} is temporarily isolated after repeated failures` |
| `SCRIPT_TENANT_BUSY` | `RESOURCE_EXHAUSTED` | 租户准入的批数或字节数超出，或自己的批占用执行名额、等待到期（第 6.3 节）；草稿并发已满 | 租户的脚本并发已满，请稍后重试 | `Too many concurrent script executions for the tenant; retry later` |
| `UNAVAILABLE`（公共） | `UNAVAILABLE` | product 不可用、副本过载、剩余 deadline 容不下执行预算、CPU 争用用完预算、执行子进程不能启动 | 脚本服务暂不可用，请稍后重试 | 公共目录 |
| `INTERNAL`（公共） | `INTERNAL` | 源码摘要或版本不符，metadata `cause=source_mismatch`；panic 等未预期错误不带 `cause`，调用方按平台侧故障处理 | 服务内部错误 | 公共目录 |

- 各错误的 metadata 以 `errors.proto` 的注释为准。
- 英文模板由 `service.RegisterMessages` 在装配时注册到 `errorx.Catalog`，单测核对 `ScriptErrorReason` 的每个取值都有哨兵与模板。
- 兼容性：不修改 proto 的字段与枚举，`buf breaking` 无变化。

### 9.3 P3 规则专池

[规则脚本契约](../../api/proto/iot/script/v1/internal_service.proto)和 [P3 接入设计](p3-integration.md)第 7 节规定规则专池的接口、授权、限额及故障语义。部署时单独加载 `configs/script-rule.yaml`，只允许 rule 调用 `BatchTransformRule` 和 `RunDraftRuleScript`。专池的服务名仍为 script，签名 kid 与产品池分离，禁止借用其他池。单个 `pkg/scriptclient` 实例只能连接一种池。

```mermaid
sequenceDiagram
    participant R as rule
    participant S as script-r0
    participant W as 隔离执行子进程
    R->>S: BatchTransformRule 完整不可变引用及裁剪后的输入
    opt 该规则节点的源码缓存未命中
        S->>R: ResolveRuleScript
        R-->>S: 已发布节点源码及摘要
        S->>S: 核对请求、返回与本地计算的摘要
    end
    S->>W: 带来源标记的 LOAD 与 RUN
    W-->>S: 每条独立的结果或受控错误
    S-->>R: 同序 ScriptOutput
```

- 客户端熔断、服务端缓存和编译帧共同区分产品版本与规则引用。规则引用含租户、规则、发布版本、节点和源码 SHA-256。拒绝摘要不一致、无法定位或未发布的节点，禁止回退到最新版本。日志只记录定位键和错误类型。
- 入口固定为 `transform(input)`。每条输入使用独立运行时，在租户顶层代码执行前移除 `Date` 和 `Math.random`。只允许 JSON 对象输入，主题为空，输出为一份对象或数组。输入或输出结构错误单独标记失败，禁止暴露原始数据和异常文本。
- 已发布批次最多 16 条、合计输入不超过 3.5 MiB，单条输入输出各不超过 256 KiB。保留批内唯一 ID 与顺序，沿用单条和整批资源限制。已发布调用时限 2 秒，草稿调用 `script.draft_timeout` 默认且最长 5 秒。草稿只接受一个显式样例，不读写已发布源码缓存和熔断器。
- 规则池每副本执行槽至多 4 个，已接受未完成请求至多 256 批和 128 MiB。每租户并行至多 2 批，另允许等待 32 批，请求合计至多 48 MiB。配置只允许收紧，超限拒绝启动。客户端对草稿和已发布结果均拒绝成功项携带错误、说明超过 256 字节等异常回执，并把合法的非空错误说明转为固定状态名。
- 子进程通信帧同时升级。父进程与子进程须使用同一二进制。按池独立排空并滚动更新，规则池故障时原产品解码、编码和转换保持独立。

## 10. 事件

不适用：本服务不发布也不消费事件，没有 NATS 账号（数据面契约 §11.1）。

## 11. 配置

`services/script/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_SCRIPT_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 默认 | 说明与校验 |
|---|---|---|
| `app` | `name=script` | 进程级配置 |
| `grpc` | `:9000`；`max_recv_msg_size` 4 MiB，`max_send_msg_size` 17 MiB | 发送上限覆盖 16 MiB 整批输出与逐条元数据 |
| `pool.name` | 无，必填 | `^[a-z0-9][a-z0-9-]{0,31}$` |
| `principal_token` | 60 s，受众 `iot-internal` | 登记 processor、command、product 的 kid，只允许 SERVICE 主体（ADR-0027） |
| `service_token` | `scriptdev1`（`make env` 随机生成） | 调用 product 的服务身份签名密钥 |
| `internal.callers` | `processor`: decode、encode、transform；`command`: encode；`product`: `script:draftScript:run` | 只能出现这三个服务与表中的权限码，配置校验强制 |
| `product` | `dns:///product:9000`，超时 1 s | `grpcx.ClientConfig` |
| `exec.slots` | 4 | 2～32；执行子进程数，必须大于 `tenant.max_concurrency`，不应超过 CPU 限额 |
| `exec.max_pending_batches` | 256 | 1～4096 |
| `exec.max_pending_bytes` | 134217728（128 MiB） | ≥ 16 MiB |
| `worker.memory_limit_bytes` | 268435456（256 MiB） | 256 MiB～1 GiB；子进程自身约占 80 MiB，下限使批末更换阈值高于日常占用，并为单次执行留出约 100 MiB（第 4.3 节） |
| `tenant.max_concurrency` | 2 | 1～`exec.slots` − 1 |
| `tenant.max_queued` | 32 | 0～1024；默认值为第 6.3 节最大在途数的 2 倍以上 |
| `tenant.max_pending_bytes` | 50331648（48 MiB） | ≥ 4 MiB，且小于 `exec.max_pending_bytes` 的一半 |
| `breaker.resource_consecutive` | 5 | 1～100 |
| `breaker.resource_ratio` / `breaker.resource_min_samples` | 0.5 / 20 | (0, 1] / 1～1000 |
| `breaker.failure_consecutive` | 100 | 10～10000 |
| `breaker.window` / `breaker.open_timeout` | 60 s / 30 s | 10 s～10 min / 5 s～10 min |
| `cache.max_entries` / `cache.max_bytes` | 4096 / 67108864（64 MiB） | 1～100000 / ≥ 1 MiB |

第 5.4 节的固定上限、草稿并发 1、回源失败缓存 10 s、批末更换阈值（内存上限的一半）是代码常量。进程内存由部署环境变量 `GOMEMLIMIT` 设置（第 12 节）。

## 12. 容量评估

| 维度 | 估算值 | 依据 / 假设 | 压测实测 |
|---|---|---|---|
| 执行速率 | 全部池约 2000 次/秒，每副本约 500 次/秒 | 1 万 msg/s × 透传占比 10%，每条上行执行一次解码、一次应答编码（`sys.ack = 1`）；command 的下行编码约 10 次/秒；2 个池 × 2 副本 | 单副本 498.7 次/秒，3000 条全部成功，批耗时 P99 为 4.52 ms |
| 槽位占用 | 每副本约 0.6 / 4 | 单条约 1 ms 脚本 + 0.2 ms 运行时与管道开销 | 每秒约 500 次时平均 0.55 / 4，满载 3.90 / 4 |
| 副本执行上限 | 约 3300 次/秒 | 4 个槽位 ÷ 1.2 ms | 8 个租户连续发满批，成功 2108 次/秒 |
| 单租户上限 | 每副本约 1600 次/秒；单条 40 ms 的脚本约 50 次/秒 | 2 个槽位 ÷ 单条耗时；超出后在调用方与本服务排队（第 6.3 节） | 1 / 10 / 40 ms 目标对应成功 1488 / 321 / 90 次/秒，各组全部成功 |
| 在途调用 | 每租户 ≤ 2 × 调用方进程数；每池 ≤ 32 × processor 副本数 | `pkg/scriptclient` 的限制与 processor 的并发上限；4 个 processor 副本时 128，低于副本准入 256 批 | 32 租户并发读不同版本，服务端在途峰值 32 批；单租户满批时为 2 批 |
| 回源 | 每副本冷启动约 1000 次，稳态接近 0 | 2 万产品 × 10% 透传 ÷ 2 个池，每个脚本版本每副本一次 | 2、4 核容器各读 1000 个产品，首次均回源 1000 次，重放均为 0 次 |
| 服务进程内存 | `GOMEMLIMIT` 640 MiB | 请求 128 MiB（含解码副本约 256 MiB）、4 × 16 MiB 输出及编码副本 128 MiB、源码缓存 64 MiB、运行时约 100 MiB | 父进程 RSS 采样峰值 49.6 MiB，含压测客户端 |
| 执行子进程内存（`VmData`） | 上限 4 × 256 MiB；空闲时每个约 80～110 MiB，不超过 128 MiB | `RLIMIT_DATA`；新子进程约 80 MiB，其余为堆与编译缓存；批末更换阈值 | 基线结束时单个子进程 83.6～83.9 MiB，满批和慢租户场景结束时最高 88.6 MiB |
| 容器规格 | 内存限额 2 GiB；CPU 请求 1、限额 4 | 内存 ≥ `GOMEMLIMIT` + 槽位数 × 子进程上限 + 256 MiB（1920 MiB）；CPU 限额不低于槽位数，使失控脚本占满自己的槽位时其他槽位仍有 CPU | 限额 4 核、2 GiB，`memory.current` 采样峰值 81.9 MiB，未发生容器 OOM |
| 副本数 | P2 每池 2；生产按 CPU 使用率 60% 扩容 | 生产基线 10 万 msg/s 约 2 万次/秒，约需 6 个副本的执行能力，按 2 倍余量为 12 个 | P5 |

在 `services/script` 下执行以下命令即可复测**单副本容量**。

```sh
GOWORK=off go test -tags=integration -run '^$' -bench '^BenchmarkReplica$' -benchtime=1x -timeout=6m -count=1 -v ./server
```

测试分别设置 2 核和 4 核限额。共享主机为 Ryzen 7 9800X3D，Linux amd64，Go 1.27.5。容器内使用正式脚本服务和受限子进程，product 由本地 gRPC 服务提供固定版本源码，客户端通过 TCP 发送带签名的请求。基线持续 6 秒，解码与编码各半，每批一条。满载与单租户场景各持续 4 秒，每批 16 条。需要将测试容器绑定到指定逻辑核心时可设置 `IOT_TEST_SCRIPT_CPUSET`，例如双核下设置 `0,2` 并选择 `-bench '^BenchmarkReplica$/^2$'`。

上表的吞吐、内存与槽位占用来自 4 核短测。以 4 租户共 20 次草稿试跑的执行时长中位数换算循环次数，50000 次循环测得 9.35 ms。目标时长依校准换算，不同并发度下实际耗时会变化。每 97 ms 采集一次槽位和内存，错开 100 ms 的发包周期，采样峰值可能漏掉短时分配。测试客户端直接调 gRPC，在途峰值反映该组输入下服务端同时处理的批数。

验证**同副本隔离**时，轻量租户每秒发送 100 个单条请求，先测 3 秒，随后另一租户依次执行死循环、不可中断原生函数、回溯正则和申请 1 GiB 内存，各测 3 秒。每个失控版本触发熔断后换用新版本。轻量租户各组均成功 300/300，批耗时 P99 从 4.69 ms 变为 10.27 / 7.24 / 8.45 / 7.99 ms。失控脚本均未返回成功，服务进程维持运行。

在**多个慢租户同池**的场景下，第 6.3 节的 50 个轻量租户合计每秒 20 批，分别与 2、3 个慢租户同测 10 秒。每个慢租户持续保持 4 批在途，单条耗时目标 45 ms，分别用校准后的循环次数和脚本内部的 `Date.now()` 控制。两核绑定 0、2，四核绑定 0～3，均使用两个物理核心。以下各组轻量租户均成功 3200/3200 条，表内为轻量租户排队 P99。

| 容器核数 | 2 个慢租户，循环校准 | 3 个慢租户，循环校准 | 2 个慢租户，墙钟 45 ms | 3 个慢租户，墙钟 45 ms |
|---|---|---|---|---|
| 2 | 31.88 ms | 46.12 ms | 100.98 ms | 32.87 ms |
| 4 | 0.028 ms | 6.81 ms | 10.42 ms | 26.29 ms |

三个慢租户自己仍有部分请求未能及时分到槽位。按循环校准、固定墙钟的顺序，慢租户得到 `UNAVAILABLE` 的条数在两核下为 16、64，四核下为 48、64。四核的两个与三个慢租户组分别有 1 条、3 条超时。其余未执行的慢租户请求均为 `SCRIPT_TENANT_BUSY`。短测不包含调用方转存和补处理，需在链路压测中另验最终结果；连续内存另见第 12.1 节。

**宿主 CPU 争用复测**时，16 个逻辑核心的主机一分钟平均负载升到约 100，2 核与 4 核容器校准 50000 次循环分别耗时 37.69、30.79 ms。基线为每个租户最多一个在途请求，实际发送速率被等待时间限制。两组均未达到每秒 500 条目标。下表是轻量租户执行结果，每个慢租户仍保持 4 批在途。除按校准次数循环外，另以脚本内部的 `Date.now()` 控制单条持续约 45 ms，分开观察定长占用。混合组每组 3200 条，未成功的条目均为平台返回 `UNAVAILABLE`，未误判为脚本异常。

| 容器核数 | 基线成功速率 | 2 个慢租户，循环校准 | 3 个慢租户，循环校准 | 2 个慢租户，墙钟 45 ms | 3 个慢租户，墙钟 45 ms |
|---|---|---|---|---|---|
| 2 | 340.7 条/秒 | 3168 条 | 2224 条 | 2608 条 | 2256 条 |
| 4 | 281.4 条/秒 | 2720 条 | 2032 条 | 2768 条 | 2176 条 |

同一轮中四类失控脚本仍全部失败或熔断，2、4 核容器的轻量租户分别成功 1192/1192、1196/1196 条，P99 最大增量分别为 12.18、17.25 ms。CPU 限额只约束上限，宿主过载时不能保证分配到相应核数。此轮混合组未达到持续满载时轻量租户零拒绝的目标。

**瓶颈与扩展方式**：首个瓶颈是单租户的执行槽位（慢脚本），其次是副本 CPU。总量不足时增加副本；单个大租户使同池排队变长时，为它配置专属池。单条平均耗时超过约 10 ms 的脚本，在流量较大或积压恢复时可能延后处理，超出转存上限的部分得到 6801（第 6.3 节），product 的脚本编辑页应提示耗时。

### 12.1 单副本连续内存测试

S7 的长测以接近单副本上限的速率连续运行 4 小时：每秒 2000 条，为日常速率的 4 倍，共 2880 万条。它通过额外的 `scriptsoak` 测试标签和显式时长启动。以下命令在仓库根目录执行，需要 Linux、Docker 和 Bash 或 Zsh。它会启动独立测试容器，不依赖已部署的服务。默认集成测试和容量基准不会触发长测。

```sh
mkdir -p tmp
report=$(mktemp -d "$PWD/tmp/script-soak.XXXXXXXX")
export GOWORK=off TMPDIR="$report" GOTMPDIR="$report"
cd services/script
set -o pipefail
IOT_TEST_SCRIPT_SOAK_DURATION=4h IOT_TEST_SCRIPT_SOAK_INTERVAL=1m \
IOT_TEST_SCRIPT_SOAK_RATE=2000 IOT_TEST_SCRIPT_SOAK_BATCH=4 IOT_TEST_SCRIPT_SOAK_CORES=4 \
go test -v -count=1 -tags=integration,scriptsoak -run '^TestReplicaSoak$' \
  -timeout=5h ./server 2>&1 | tee "$report/soak.log"
```

| 环境变量 | 设置 |
|---|---|
| `IOT_TEST_SCRIPT_SOAK_DURATION` | 显式设置 2 秒至 24 小时。测试超时应额外覆盖静态编译、容器启停和最后一批请求的处理 |
| `IOT_TEST_SCRIPT_SOAK_INTERVAL` | 默认取 1 分钟与时长一半的较小值。至少 1 秒，需将时长等分为 2～2880 段，以限制日志量 |
| `IOT_TEST_SCRIPT_SOAK_RATE` | 每秒 1～4000 条，默认 500。按租户交替发解码和编码请求 |
| `IOT_TEST_SCRIPT_SOAK_BATCH` | 每批 1～16 条，默认 1 |
| `IOT_TEST_SCRIPT_SOAK_CORES` | 容器 CPU 限额 1～4，默认 4。可另用 `IOT_TEST_SCRIPT_CPUSET` 指定可用的逻辑核心 |

负载使用与单副本短测相同的静态程序、真实签名 gRPC 调用和受限子进程。容器为非 root、只读根文件系统、丢弃全部 capabilities，内存 2 GiB。父进程的 `GOMEMLIMIT` 为 640 MiB，4 个子进程分别限制数据段为 256 MiB。运行前以 20 次草稿请求校准循环次数，单条约 1 ms。随后最多 50 个租户错开发包。长测仅保留累计计数，不积累逐条耗时与排队时间。

按上述配置，开始与结束均采样，共 241 个点。每条 `SOAK_SAMPLE` 后的 JSON 包含 UTC 时间、已过毫秒数、父进程 RSS、各子进程的 PID、RSS 和 `VmData`、子进程数、容器内存以及累计的解码、编码、成功、失败、过载、熔断和进程退出计数。在线日志断线时，结束后用容器完整日志回填，读取时按 `index` 排序。父进程包含测试客户端与模拟 product。RSS 汇总会重复计算共享映射，核对容器限额应查看 `container_kib`。采样峰值可能漏掉短时分配。

结束时 `SOAK_SUMMARY` 给出实际持续时间、目标和实发数量、成功与失败数、三项内存采样峰值。未达到目标发送量、请求失败、启动失败、异常退出、容器 OOM、首末子进程数不符或缺少采样点都会令测试失败。结合首末值与中间走势检查是否持续增长，并通过 PID 和回收计数核对内存下降是否来自子进程更换。

把上例的时长、间隔、速率和核数分别改为 `30s`、`5s`、`10`、`1`，测试超时设为 `5m`，可快速检查采样和退出行为。

**2026-12-26 实测**（Ryzen 7 9800X3D，容器 4 核）：4 小时发送 2880 万条，全部成功，没有超时、过载、熔断、子进程崩溃或回收，4 个子进程的 PID 始终不变。内存在第 1 小时内升到稳定值，此后基本不变：

| 时刻 | 父进程 RSS | 4 个子进程 RSS 合计 | 容器内存 |
|---|---:|---:|---:|
| 开始 | 37.9 MiB | 142.8 MiB | 71.1 MiB |
| 1 小时 | 48.9 MiB | 197.3 MiB | 122.7 MiB |
| 2 小时 | 49.2 MiB | 197.6 MiB | 123.0 MiB |
| 3 小时 | 49.3 MiB | 197.7 MiB | 123.4 MiB |
| 4 小时 | 49.0 MiB | 198.2 MiB | 123.3 MiB |
| 采样峰值 | 52.5 MiB | 199.4 MiB | 127.6 MiB |

第 1 小时之后按全部采样点拟合，容器内存每小时增加 0.31 MiB。周期超过 4 小时的缓慢变化不在本测试的覆盖范围内，由运行期的容器内存指标观察。

## 13. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测 | 处置与降级 |
|---|---|---|---|
| 脚本死循环 | 占用该租户的执行槽位，熔断后每 30 s 约 50 ms | `iot_script_exec_failures_total{reason="timeout"}`、`IotScriptCircuitOpen` | `Interrupt` 中断；连续 5 次后熔断 |
| 原生函数不返回、超大分配 | 损失一个执行子进程，约 50～170 ms 后恢复 | `iot_script_worker_exits_total{reason}` | 终止并更换子进程，结果归到该条输入；熔断同上 |
| 编译超时或编译中退出 | 该脚本版本的批返回 `SCRIPT_COMPILE_FAILED`，每批损失一个子进程 | `iot_script_rejections_total{reason="compile_failed"}` | 连续 5 次后熔断；草稿的时限更短，多数在发布前即被发现 |
| 脚本普遍抛出异常 | 该产品的设备收到 6801 | `iot_script_exec_failures_total{reason="exception"}` | 不影响其他脚本；连续 100 次后熔断 |
| product 不可用 | 未缓存的脚本不能执行 | `iot_script_source_loads_total{result="error"}` | 已缓存的照常；未缓存的返回 `UNAVAILABLE`，由调用方转存重试 |
| product 中的脚本内容损坏 | 该脚本版本的消息进 DLQ，下行指令失败 | `IotScriptSourceMismatch` | 返回 `INTERNAL`，不影响其他脚本版本；重新发布脚本后重放 DLQ |
| 副本过载 | 排队变长 | `iot_script_queue_wait_seconds`、`iot_script_rejections_total{reason="overloaded"}` | 返回 `UNAVAILABLE`，计入调用方的按池熔断并暂停拉取；增加副本 |
| 单租户过载 | 该租户的消息转存 SCRIPT_RETRY 延后处理，超出转存上限的得到 6801（processor 设计 §6.8） | 调用方的过载告警；本服务的 `IotScriptTenantBusy` | 优化脚本、提高配额，或迁入专属池 |
| 容器 CPU 被限流或宿主繁忙 | 单条往返变长，一批可能执行不完 | `iot_script_exec_duration_seconds`、`iot_script_rejections_total{reason="overloaded"}`、容器 CPU 限流 | 时限到期时核对子进程 CPU 时间（D8）；因此用完整批预算时返回 `UNAVAILABLE`，由调用方转存重试（第 6.1 节）。子进程连续 250 ms 得不到 50 ms CPU 时仍会误判超时 |
| 执行子进程不能启动 | 槽位减少，直至副本不可用 | `IotScriptWorkerStartFailing`、`/readyz` | 后台按退避重试，连续 3 次失败后不就绪，K8s 摘流，其他副本承担流量；故障消除后自动恢复就绪 |
| 服务进程崩溃、容器内存耗尽 | 该副本在途请求中断，缓存与熔断状态清空 | `IotScriptPodRestarting`、调用方的 `IotScriptRunnerUnavailable` | 容器重启；调用方把被中断的请求转存 SCRIPT_RETRY，并按数据面契约 §8.3 隔离疑似的脚本版本 |
| 整池不可用 | 该池租户的脚本消息延后处理 | 调用方的 `IotScriptRunnerUnavailable` | 数据面契约 §12.5 |
| 实例被杀 / 滚动升级 | 同「服务进程崩溃」/ 无感 | — | 优雅退出见第 6.6 节 |

**超时与重试**

| 调用 | 超时 | 重试 | 幂等保障 |
|---|---|---|---|
| 批量方法 | 调用方 2 s；服务端预算 1.5 s | 服务端与 gRPC 客户端都不重试；由调用方在消息层重试 | 无副作用 |
| `RunDraftScript` | 调用方 5 s；服务端预算 1.5 s | 不重试 | 无副作用 |
| `ResolveProductScript` | 1 s；等待它的批最多等到准备时间 `B − E` 用完 | `pkg/grpcx` 对 `UNAVAILABLE` 重试，在 1 s 内完成 | 只读 |

**提交点与一致性**：本服务没有提交点。响应返回前的任何失败都可以整批重做；消息的提交与重试由调用方负责（数据面契约 §5.9、§12.1）。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 服务间 mesh mTLS + 内部主体令牌（ADR-0027） |
| 授权 | `internal.callers` 逐方法放行，拒绝计入 `iot_script_internal_calls_total{result="denied"}`；USER / APP 主体一律拒绝 |
| 多租户 | 源码缓存、子进程的编译缓存与熔断的键都含租户 ID（SEC-55）；源码由 product 在该租户的事务内读取，租户与产品不匹配时返回不存在；一次请求只含一个脚本版本，不能混合租户 |
| 对象级权限（BOLA） | 不适用：没有面向用户的接口，脚本的访问控制在 product |
| 敏感字段 | 源码、输入、输出、脚本抛出的消息都不写日志、不进入 span 属性与错误说明；本服务不解密任何凭据 |
| 出站请求 | 只访问 product 的 gRPC 与 OTel Collector。NetworkPolicy：入站只允许 processor、command、product 与 Prometheus，出站只允许 DNS、product、OTel Collector |
| 用户脚本 | 只在执行子进程中运行（SEC-80～82） |
| 容器 | distroless、非 root、只读根文件系统、丢弃全部 capabilities、`RuntimeDefault` seccomp；这些约束下启动子进程、`setrlimit`、读取子进程 CPU 时间与 `VmData` 的可用性由 S2 的沙箱集成测试验证 |
| 审计 | 不产生审计：没有写操作；草稿运行与发布的审计归 product |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 被攻破的其他服务冒充 processor 调用，借平台执行任意脚本 | kid 与服务名绑定，逐方法白名单；NetworkPolicy 限制入站；拒绝即告警 |
| T 篡改 | 源码在传输或存储中被改动；脚本修改内建对象影响其他租户 | 核对 `source_sha256`；每条输入使用新的运行时，修改不会保留 |
| R 抵赖 | 租户否认发布过失控的脚本 | 发布审计在 product；熔断日志记录租户、产品、版本与时间 |
| I 信息泄露 | 脚本读取其他租户的数据、服务密钥、容器内的文件；错误信息带出源码或报文 | 运行时没有宿主能力，解析时关闭 source map；子进程不继承环境变量与文件描述符；错误说明只含固定文字与位置 |
| I 信息泄露 | goja 自身缺陷使脚本取得宿主执行能力（剩余风险） | goja 为纯 Go、内存安全；容器无 capabilities、根文件系统只读、出站只有 product，本服务只持有自己的服务身份密钥；跟踪 goja 的安全更新 |
| D 拒绝服务 | 死循环、灾难性回溯正则、编译期展开、超大分配、超大输出、大报文占满准入额度、大量脚本版本轮流失控 | 第 5.4 节的上限、执行子进程、租户的批数与字节配额（轮流使用多个脚本版本时仍受同一租户配额约束）、熔断、按租户分池 |
| D 拒绝服务 | 频繁运行失控草稿 | 每租户每副本 1 个草稿并发，计入租户执行数；product 对北向接口限流 |
| E 权限提升 | 经 `Function` 构造器或原型链绕过白名单 | 删除动态编译能力；全局名称集合与原型构造器由单测逐项核对 |

## 15. 监控告警

**指标**（注册到 `app.Metrics()`，标签不含租户与产品）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_script_exec_duration_seconds` | histogram | `pool` | 已发布脚本的单条执行耗时（子进程内测得，取墙钟与 CPU 时间中较小的一个，不含等待 CPU 的时间）；桶为 0.1、0.25、0.5、1、2.5、5、10、25、50、100、250 ms |
| `iot_script_exec_failures_total` | counter | `pool`、`reason` | 逐条失败，`reason` 取第 5.5 节的 8 个值 |
| `iot_script_circuit_open_total` | counter | `pool` | 服务端熔断打开次数，含探测失败后的重新打开 |
| `iot_script_rejections_total` | counter | `pool`、`reason`（`circuit_open` / `compile_failed` / `tenant_busy` / `overloaded`） | 没有逐条结果的整批错误，不含回源失败；`overloaded` 为其余全部 `UNAVAILABLE`：副本准入、等待槽位到期、CPU 争用用完预算、执行子进程不能启动 |
| `iot_script_queue_wait_seconds` | histogram | `pool` | 从取得源码到取得执行槽位的等待 |
| `iot_script_worker_busy` | gauge | `pool` | 执行中的子进程数；与 `iot_script_worker_slots` 相除为占用率 |
| `iot_script_worker_slots` | gauge | `pool` | 配置的执行槽位数 |
| `iot_script_worker_exits_total` | counter | `pool`、`reason`（`timeout` / `memory` / `crash` / `recycle`） | 执行子进程退出，含编译阶段与草稿 |
| `iot_script_worker_start_failures_total` | counter | `pool` | 执行子进程启动失败，含 READY 超时与版本不符 |
| `iot_script_source_loads_total` | counter | `pool`、`result`（`hit` / `loaded` / `not_found` / `mismatch` / `error`） | 源码缓存查询与回源结果；`mismatch` 为版本或摘要不符 |
| `iot_script_draft_runs_total` | counter | `pool`、`result`（`ok` / `failed` / `compile_error` / `rejected`） | 草稿运行 |
| `iot_script_internal_calls_total` | counter | `caller`、`method`、`result`（`allowed` / `denied`） | 与其他服务同名指标一致 |

按增量告警的固定标签组合在启动时预先输出为 0。gRPC 的 RED 指标、`process_*`、`go_*` 由 pkg 提供。

**日志**：熔断打开为 WARN，关闭为 INFO；执行子进程因 `timeout`、`memory` 退出为 WARN，由父进程终止时附带往返时长 `elapsed_ms` 与 CPU 时间 `cpu_ms`，`crash` 为 ERROR（含 Go 运行时错误的首行，截断到 200 字节）；源码内容不符为 ERROR；都带 `tenant_id`、`product_id`、`script_version`、`function`。租户配额拒绝按租户每分钟至多一条 WARN。gRPC 访问日志由 pkg 输出，`SCRIPT_CIRCUIT_OPEN` 与 `SCRIPT_TENANT_BUSY` 为 INFO。

**追踪**以批次为单位。`script.Execute` 记录 `iot.tenant_id`、`iot.product_id`、`script.version`、`script.function`、条数与失败数，进入排队阶段时还记录 `script.queue_wait_ns`。只有回源时才创建 `script.LoadSource`。不为单条输入创建 span。执行与排队耗时直方图将采样的 trace ID 附在 exemplar 上。

**看板** `iot-script.json`：请求速率与错误、燃烧率、批耗时、单条耗时、失败原因、熔断与拒绝、槽位占用与等待、子进程退出、源码缓存、草稿、内部调用、CPU（含限流）与内存，按 `pool` 筛选。

**告警规则**（runbook 在 `docs/ops/runbooks/script/`）

| 告警 | 表达式摘要 | 持续时间 | 级别 | runbook |
|---|---|---|---|---|
| `IotScriptCircuitOpen` | `increase(iot_script_circuit_open_total[10m]) > 0`（调用方侧条件由 processor、command 的规则覆盖） | 0 | warning | `iot-script-circuit-open.md` |
| `IotScriptTenantBusy` | `increase(iot_script_rejections_total{reason="tenant_busy"}[10m]) > 0` | 5m | warning | `iot-script-tenant-busy.md` |
| `IotScriptOverloaded` | `rate(iot_script_rejections_total{reason="overloaded"}[5m]) > 0` | 2m | warning | `iot-script-overloaded.md` |
| `IotScriptSourceUnavailable` | `rate(iot_script_source_loads_total{result="error"}[5m]) > 0` | 5m | warning | `iot-script-source-unavailable.md` |
| `IotScriptSourceMismatch` | `increase(iot_script_source_loads_total{result="mismatch"}[10m]) > 0` | 0 | critical | `iot-script-source-mismatch.md` |
| `IotScriptWorkerCrash` | `increase(iot_script_worker_exits_total{reason="crash"}[10m]) > 0` | 0 | warning | `iot-script-worker-crash.md` |
| `IotScriptWorkerStartFailing` | `increase(iot_script_worker_start_failures_total[2m]) > 0` | 5m | warning | `iot-script-worker-start-failing.md` |
| `IotScriptPodRestarting` | `changes(process_start_time_seconds{job="script"}[30m]) > 1` | 0 | critical | `iot-script-pod-restarting.md` |
| `IotScriptInternalCallsDenied` | `increase(iot_script_internal_calls_total{result="denied"}[10m]) > 0` | 0 | warning | `iot-script-internal-calls-denied.md` |
| `IotScriptAvailabilityBudgetBurn` | 可用性 SLO 多窗口燃烧率 | — | critical / warning | `iot-script-availability-budget-burn.md` |
| `IotScriptLatencyBudgetBurn` | 延迟 SLO 多窗口燃烧率 | — | critical / warning | `iot-script-latency-budget-burn.md` |

- 整池不可用由调用方的 `IotScriptRunnerUnavailable` 覆盖。
- `IotScriptCircuitOpen` 的处置：从 WARN 日志定位租户、产品与版本，通知租户修正脚本；需要长期屏蔽时使用 processor、command 的管理入口。
- `IotScriptSourceMismatch` 的处置：立即通知租户重新发布脚本，或经管理入口打开该版本的熔断，再重放 DLQ。DLQ 容量 512 MiB、写满丢最旧，一个 100 条/秒的产品约 1.5 小时即可写满。
- 燃烧率规则手写在 `deploy/observability/prometheus/rules/script.rules.yaml`，窗口与倍数同 P1 各服务：critical 为 1h / 5m 14.4 倍或 6h / 30m 6 倍，warning 为 1d / 2h 3 倍或 3d / 6h 1 倍。

**SLO**（规格 `deploy/observability/slo/script.yaml`）

| SLI | 目标 | 窗口 | 说明 |
|---|---|---|---|
| 可用性：`InternalService` 非服务端错误占比（`Unavailable`、`Internal`、`Unknown`、`DeadlineExceeded`、`DataLoss` 为服务端错误） | 99.9% | 30d | 租户原因的拒绝不计为错误 |
| 延迟：三个批量方法耗时 < 250 ms 的请求占比 | 99% | 30d | `grpc_server_handling_seconds_bucket{le="0.25"}`，不含 `RunDraftScript` |

**健康检查**：`/healthz` 只反映进程存活；`/readyz` 检查执行子进程（连续 3 次启动失败为不就绪，任一次成功即恢复）。product 不纳入就绪判断，因为已缓存的脚本仍可执行，同时摘除全部副本只会扩大故障。

## 16. 包结构

```text
services/script/
├── cmd/script/main.go             # cli.Execute：serve、version、probe 与隐藏子命令 worker
├── conf/conf.go                   # 配置、默认值、校验
├── server/                        # 组合根：Serve、Register（供 allinone）、WorkerCommand
└── internal/
    ├── service/                   # InternalService：proto 转换、id 与 JSON 检查；RegisterMessages
    ├── biz/
    │   ├── script.go              # Key、Source、Function、Input、Output、固定上限、端口
    │   ├── errors.go              # 领域错误哨兵
    │   ├── execute.go             # 批执行与草稿运行
    │   ├── admission.go           # 租户与副本准入、执行槽位的等待规则
    │   └── breaker.go             # 按脚本版本的熔断，两类失败分别计数
    └── data/
        ├── source.go              # 源码缓存与回源（pkg/productclient）
        ├── metrics.go             # 指标
        ├── executor/              # 父进程侧：子进程启动、会话、终止与更换
        ├── frame/                 # 父子进程的帧编解码
        └── sandbox/               # 子进程侧：主循环 Serve、goja 运行时、白名单、入口调用、输出转换
```

端口在 S1 中先行合入，供 S2、S3 并行实现：

```go
// Key 标识一个已发布的脚本版本。
type Key struct {
    TenantID, ProductID uuid.UUID
    Version             int64
}

// Source 是一份脚本源码。
type Source struct {
    Code string
}

// SourceProvider 返回已发布脚本的源码，由 data 层以缓存加回源实现，返回前已核对版本与摘要。
// 不存在时返回 ErrScriptNotFound，内容不符返回 INTERNAL，依赖故障返回 UNAVAILABLE。
type SourceProvider interface {
    Load(ctx context.Context, key Key, fn Function) (Source, error)
}

// Engine 管理执行子进程。Acquire 取得一个空闲子进程，直到 ctx 结束；
// 每租户的执行数与等待次序由 biz 控制。
type Engine interface {
    Acquire(ctx context.Context, key Key, fn Function) (Session, error)
}

// Session 是一批输入对一个执行子进程的独占使用，不能并发调用，用完必须 Release 一次。
type Session interface {
    // Load 编译脚本。key 非空时使用编译缓存；草稿传 nil，不查询也不写入缓存，并使用草稿的编译时限。
    // 语法错误、编译超时、超出内存上限或子进程退出返回 *CompileError，其 Resource 字段区分
    // 是否为资源类失败。ctx 的截止时间为整批预算；子进程不能启动，或预算用完时还没有用满
    // CPU 限额，返回 UNAVAILABLE。
    Load(ctx context.Context, key *Key, src Source) error
    // Run 执行一条输入。脚本造成的失败（含子进程被终止）在 Result 中表达，并自动更换子进程、
    // 重新加载脚本；重新加载失败由下一次 Run 返回 *CompileError。其他 error 只表示平台故障，条件同 Load。
    Run(ctx context.Context, fn Function, in Input) (Result, error)
    // Used 返回本批的有效耗时（第 6.1 节），biz 据此判断预算用完的原因。
    Used() time.Duration
    // Release 归还子进程并立即返回。槽位可以再次分配时调用 done 一次，biz 在其中归还租户的执行数：
    // 不需要补充子进程时为立即调用，否则在新子进程就绪或首次启动失败之后。
    Release(done func())
}
```

- goja 只能在 `internal/data/sandbox` 引用，由 depguard 规则 `script-sandbox` 检查：服务进程内误用 goja 会绕过内存上限与强制终止。`biz` 不引用 grpc 与 proto，由 `biz-layer` 规则检查（LAY-21）。
- `apps/allinone` 以子进程运行脚本，需要在自己的命令行注册 `server.WorkerCommand()`；`server.Register` 启动子进程时使用该子命令名。
- 时间相关逻辑使用注入的时钟；gobreaker 直接使用系统时间，熔断的时间推进用 `testing/synctest` 测试。

## 17. 测试策略

| 层次 | 内容 |
|---|---|
| 单元 `biz` | 第 6.1 节流程图每个分支一个用例。预算：慢回源、槽位被其他租户占用、短 deadline 三种条件下，总耗时小于 `E` 的批不出现 `batch_budget`，等待不足时整批返回 `UNAVAILABLE`。归因：16 条、每条 CPU 40 ms、准备时间已用满时，墙钟被拉长到 80 ms 的批与最后一条被提前终止的批都整批返回 `UNAVAILABLE`；含两次强制终止、墙钟与 CPU 时间相同的批，未执行的条目返回 `STATUS_TIMEOUT`，已有结果保留。准入：一个租户用满自己的批数或字节额度时，其他租户仍通过准入；槽位的分配次序与最后一个槽位的保留；等待到期的两种归类。熔断：第 7.1 节判定表逐格一个用例，未判定之后的正常批能关闭熔断；计数规则；同租户两个产品同版本号互不影响；提前结束与保留成功结果。编译失败的返回与计数。覆盖率 ≥ 70% |
| 单元 `sandbox` | 全局名称集合与第 5.3 节逐一相等；三种原型构造器不可用；源码末行的 `sourceMappingURL` 指向 FIFO、存在的文件、相对路径或 `data:` 内联映射时，编译立即完成、不打开文件，错误位置不变；三个入口的参数类型与合法、非法返回值（含 `Date`、包装对象、返回标量的 `toJSON`、函数）；`let` / `const` 入口；`async` 返回值；每条输入的运行时互相独立；加载草稿不改变编译缓存；错误说明不含源码、报文与抛出的消息。已定义的入口：顶层代码抛出异常、顶层代码死循环、只实现部分入口、入口对空报文抛出异常四种草稿，前两种为空，后两种与源码一致。主循环 `Serve` 以 `io.Pipe` 在测试进程内运行，计入覆盖率 |
| 单元 `executor` | 以测试二进制自身作为子进程（可执行文件路径由构造参数传入），在 `TestMain` 中进入主循环或模拟的异常子进程：正常往返、版本不符、超长帧、启动失败、父进程关闭管道后子进程退出、提前送入的多批与大报文按次序返回、中间一条超时或子进程退出时只有它失败且其余得到正确结果、批次提前结束或取消后更换子进程、标准错误首行到退出原因的映射；连续 3 次启动失败后不就绪，故障消除后在没有任何请求的情况下恢复就绪；空闲子进程异常退出后自动补充；批末 `VmData`（读取函数由构造参数传入）超过阈值时更换，不超过时保留；新子进程就绪或首次启动失败之前不归还租户的执行数。`go test -race` 的影子内存超过 256 MiB，因此这些用例不设置 `RLIMIT_DATA` |
| 沙箱集成（`integration` tag） | 外层用例以 `CGO_ENABLED=0 go test -c`（不带 `-race`）把 `executor` 的向量用例编译为静态测试程序，用 testcontainers 放进与发布镜像相同的运行镜像执行；测试程序自身兼作子进程，因此父子进程都在容器内。容器为非 root、只读根文件系统、丢弃全部 capabilities、默认 seccomp、限额 2 核。不需要预先构建服务镜像，`make test-integration` 可以直接运行。第 4.3 节每个向量重复 20 次：在时限内结束、退出原因为 `timeout` 或 `memory`、没有 `crash`、同批其余条目正确、子进程被更换；编译类向量按编译时限判定，返回 `*CompileError`；设置限额失败时子进程退出。批末更换：在同一槽位先执行租户 A 的一批，再执行租户 B 分配并保留 100 个 1 MiB 缓冲区的脚本，A 依次取 50 ms 内大量分配而被中断的脚本、含 `1n<<1000000000n` 的已发布版本、含 `1n<<300000000n`（编译结果约 36 MiB，留在编译缓存中）的已发布版本，各重复 20 次，B 都没有因内存退出，前两种情形的 `recycle` 计数增加。CPU 争用：测试程序另启动 6 个死循环进程时，典型脚本没有超时误判，单条 40 ms 的脚本连续执行 16 条，没有更换子进程的每条计入 `Used()` 不超过 50 ms |
| 服务集成 | bufconn 上的真实 gRPC 服务端 + 模拟 product；子进程为 `TestMain` 中以 `CGO_ENABLED=0 go build` 编译的 `cmd/script`（不带 `-race`），父测试进程仍以 `-race` 运行：缓存、singleflight、摘要不符、product 不可用、整批输出 16 MiB 可以被客户端完整接收；已发布版本含编译类向量时返回 `SCRIPT_COMPILE_FAILED`，5 次后返回 `SCRIPT_CIRCUIT_OPEN`，期间没有 `UNAVAILABLE`，另一租户的成功率 100%；草稿运行的 `implemented_functions` 与上一行四种草稿的预期一致 |
| 越权矩阵 | 四个方法 ×（processor、command、product、未登记服务、USER、APP），不在白名单内一律 `PERMISSION_DENIED`（TEST-48） |
| fuzz | `FuzzReadFrame`：任意字节不 panic、不超过长度上限、编码后往返一致；`FuzzEncodeBytes`：脚本返回值转换为字节，非法值返回错误；`FuzzErrorMessage`：说明不超过 256 字节、是合法 UTF-8、不含输入标记 |
| e2e | `test/e2e/script_test.go`，设备由测试进程内的 `sdk/device-go` 实现：透传产品的设备上报、收到编码后的应答、执行透传下行；只实现 `rawDataToProtocol` 的脚本，上行入库且设备收到 `code` 200 的 JSON 应答；自定义 Topic 转换；草稿调试运行 |
| 资源耗尽验收 | 按数据面契约 §12.7。脚本失控：同池两个租户，A 依次为死循环、不可中断的原生函数、回溯正则、超大分配，核对 B 的成功率、P99 与池进程退出次数。服务进程崩溃：由 `test/load/scriptproxy` 代理注入，它位于调用方与池之间，收到 A 的请求后扣住、终止目标容器、再重置调用方的连接，核对转存补处理与调用方侧熔断；不使用随机时刻的 `docker kill`，因为一次隔离调用的在途时间只有约 100 ms |
| 压测 | S7：约 2000 次/秒、解码与编码各半时的每副本执行速率；单条耗时 1 / 10 / 40 ms 时的单租户上限；单租户满批追赶积压、只有一个副本就绪、SCRIPT_RETRY 积压 10 分钟后恢复三种情形下的 `tenant_busy` 与处理结果；租户过载不丢数据：两个副本都就绪时一个单条 45 ms 的慢租户与多个轻量租户混合，以及两个、三个慢租户各自追赶不超过转存上限的积压，慢租户的消息最终全部处理成功，没有 6801；两个、三个租户以单条 45 ms、每批 16 条持续占满时，同池其他租户没有 `UNAVAILABLE`、调用方的按池熔断不打开，并记录等待 P99；CPU 限额为 2 与 4 时的隔离效果（限额 2 只用于观察）；连续 4 小时高强度的内存变化（第 12.1 节） |

## 18. 发布与回滚

**上线顺序**

1. product 部署包含 `ResolveProductScript` 的版本，白名单加入 `script`，登记本服务的公钥。
2. 部署各池，确认 `/readyz` 就绪、`iot_script_worker_slots` 正确。
3. processor、command、product 加入池配置后发布。三者的池列表与专属表必须一致，由同一份部署配置生成。

**灰度**：以池为单位先更新 `p1`，观察失败原因分布、单条 P99、子进程退出与重启，30 分钟无异常后更新 `p0`。同一池内滚动更新，不可用副本数为 0。

**回滚**：没有数据迁移，直接回滚镜像。goja 升级可能改变脚本行为，单独发布并先在一个池观察。

**增减池**

- 增加：先部署新池，再更新 processor 的 durable 与 NATS 授权（`processor-script-{pool}`），最后同时更新三个调用方的池列表。切换期间两种路由并存，不影响结果。
- 移除：三个调用方的池列表移除该池，processor 同时把它加入 `script.draining_pools`，继续处理 `iot.scriptretry.{pool}` 中剩余的消息；清空后移除该配置、durable 与 NATS 授权（[processor 设计](processor.md) §18），最后删除 Deployment。

**部署清单**：compose 提供 `script-p0`、`script-p1` 两个服务，压测时每池 2 个副本，容器内存限额 2 GiB。Helm Chart 按池名列表生成 Deployment、Service、PDB、HPA、ServiceMonitor 与 NetworkPolicy，`make lint-helm` 覆盖；生产演练在 P5。

## 19. 实现任务拆分

```mermaid
flowchart LR
  S1["S1 模块骨架与端口"] --> S2["S2 沙箱与执行子进程"]
  S1 --> S3["S3 批执行、配额与熔断"]
  S2 --> S4["S4 接口与脚本获取"]
  S3 --> S4
  T26["T2-6 pkg/productclient"] --> S4
  S4 --> S5["S5 部署与可观测"]
  S5 --> S6["S6 端到端"]
  T28["T2-8 pkg/scriptclient"] --> S6
  PN["product P-N-10"] --> S6
  SVC["connector、processor、command"] --> S6
  SIM["SDK-4、SIM-1"] --> S6
  S6 --> S7["S7 资源耗尽验收与压测"]
  SIM6["SIM-6"] --> S7
```

改动记录编号在各任务开工时以 `make next-change-id` 取得。

| 任务 | 依赖 | 内容 | 验收 |
|---|---|---|---|
| S1 模块骨架与端口 | 0100 | `services/script` 的 `go.mod`、`go.work` 登记；`conf`、`server`、`cmd`；令牌校验、调用方白名单、错误哨兵与英文模板、指标与追踪；`configs/script.yaml`；`biz` 的类型与端口；depguard 规则 `script-sandbox` | `make ci` 通过；四个方法返回 `UNIMPLEMENTED`；越权矩阵通过；配置校验逐项有用例；`ScriptErrorReason` 与哨兵、模板一一对应 |
| S2 沙箱与执行子进程 | S1 | `sandbox`（含已定义入口的检查）、`frame`、`executor`；依赖 goja | 第 17 节 `sandbox`、`executor`、沙箱集成与三个 fuzz 目标通过；第 4.3 节向量全部满足 G2、G3 |
| S3 批执行、配额与熔断 | S1 | `execute`、`admission`、`breaker`；依赖 gobreaker；以端口替身测试 | 第 17 节 `biz` 用例通过；`-race` 下并发用例稳定；biz 覆盖率 ≥ 70% |
| S4 接口与脚本获取 | S2、S3、T2-6 | `service`、`source`，完整装配；`RunDraftScript`（填写 `implemented_functions`） | G1、G5、G7、G8 的用例通过；服务集成一行通过 |
| S5 部署与可观测 | S4 | compose 两个池、`scriptdev1`、product 侧的公钥登记与调用方白名单（含 `services/product/conf` 的权限码）、Prometheus 抓取、看板、告警与规则测试、SLO、runbook、Helm 模板 | `make up` 后 product 正常启动、两个池就绪，本服务调用 `ResolveProductScript` 不返回 `PERMISSION_DENIED`；`promtool test rules`、`make lint-helm` 通过 |
| S6 端到端 | S5、T2-8、product P-N-10，已部署的 connector、processor、command，[device-sdk 设计](device-sdk.md)的 SDK-4 与 SIM-1 | 第 17 节 e2e 一行。透传收发使用 SIM-1 `assets` 中的 `raw4` 物模型、解析脚本与测试向量；设备侧的帧编解码、只实现 `rawDataToProtocol` 的脚本与 Topic 转换脚本由用例自带 | G9 |
| S7 资源耗尽验收与压测 | S6、SIM-6 | `test/load/scriptproxy` 注入代理：由 `test/load/pipeline` 启停，按时间记录每次终止容器与 A 的熔断打开；接入 SIM-6 交付的 `p2-script-alloc` 场景的 `crash` 阶段（SIM-6 的验收不含该阶段）；数据面契约 §12.7 的脚本场景；容量回填；校准参数 | 代理扣住指定租户的请求、容器终止后，调用方得到的是在途中断；G4、G10；第 17 节「压测」一行；第 12 节实测列填写完整 |

各任务对共享代码、配置、部署文件与本机环境文档的修改见附录 B。

S2 与 S3 可以并行。S4 用模拟的 product 服务端完成，不等待 P-N-10；processor 与 simulator 的验收只需要 S5 的部署。

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 草稿运行只返回错误类型与行列号，不返回脚本抛出的消息与 `console` 输出，是否足够调试 | 已决定：不返回。错误类型、行列号与完整返回值足以定位问题，需要查看中间值时让入口函数返回它（product 设计第 20 节 Q11） | product 设计 |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| — | — | 待评审 | — |

## 附录 A 遗留事项

| 编号 | 事项 | 承接阶段 | 说明与验收 |
|---|---|---|---|
| S-N-1 | rule 的转换脚本 | P3 已接入 | 见第 9.3 节和 [0249](../0249-p3-actions.md) |
| S-N-2 | 泛化 TCP / UDP 的拆包与协议插件 | P6（connector-tcp 设计） | 拆包需要连接内状态，与 D2 的无状态执行不同，须单独设计 |
| S-N-3 | 生产容量与专属池开通 | P5 | 按集群压测校准槽位、配额、HPA 阈值；给出专属池的开通与迁移步骤 |
| S-N-4 | 草稿的异常消息与 `console` 输出 | 不做（Q1） | 以后有实际需要时，字段只在 `RunDraftScript` 返回，不写日志，有长度上限 |
| S-N-5 | goja 例行升级 | 每月依赖检查 | 上游没有发布标签；升级前运行全部沙箱向量、白名单与 source map 用例，核对新增的内建函数与解析选项，单独发布 |

## 附录 B 随实现任务登记的共享配置与代码

### B.1 T2-8 与调用方：池配置

processor、command、product 使用相同的池列表与专属表，由同一份部署配置生成：

```yaml
script:
  pools:
    p0: {target: "dns:///script-p0:9000", timeout: 2s, max_attempts: 1}
    p1: {target: "dns:///script-p1:9000", timeout: 2s, max_attempts: 1}
  dedicated: {}
```

processor 另有 `script.draining_pools`（默认空），只在移除池时使用（[processor 设计](processor.md) §18）。

### B.2 S1：模块、服务身份与 depguard

- `go.work` 增加 `./services/script`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。
- `Makefile` 的 `COMPOSE_KEY_IDS` 增加 `scriptdev1`。本服务另需要 `processordev1`、`commanddev1`：由 processor 的 PR-1、command 的 C1、scheduler 的 S1 与本服务的 S1 中先开工的一方增加，两把公钥都要在 script-runner 启动前存在。
- 新增 `configs/script.yaml`，`principal_token.keys` 登记 processor、command、product 的 kid：`processordev1`、`commanddev1`、`productdev1`。
- `.golangci.yml`：规则 `script-engine` 排除了整个 `services/script/**`，不能发现服务进程内误用 goja，在它之后增加：

  ```yaml
          script-sandbox:
            list-mode: lax
            files:
              # script-runner 的服务进程不得引用 goja：只有受限的执行子进程可以运行脚本（SEC-80）
              - "**/services/script/**"
              - "!**/services/script/internal/data/sandbox/**"
            deny:
              - pkg: github.com/dop251/goja
                desc: goja 只能在执行子进程的 internal/data/sandbox 中使用
  ```

  [分层规范](../standards/layering.md) §5.1 与 SEC-03 已登记这条规则。

### B.3 S2：测试镜像

沙箱集成测试需要与发布镜像相同的运行镜像：`pkg/testutil/images.go` 增加常量 `ServiceRuntimeImage`，取值与 `deploy/docker/Dockerfile` 的 `RUNTIME_IMAGE` 相同。`make test-integration` 与 `ci.yml` 不需要修改。

### B.4 S2、S3：第三方许可证清单

`docs/security/go-licenses.tsv` 用 `scripts/third-party-licenses.sh` 重新生成，增加入口 `script`；`docs/security/third-party-licenses.md` 更新入口表与模块计数，并登记：

| 模块 | 版本 | 许可证 | 说明 |
|---|---|---|---|
| `github.com/dop251/goja` | `v0.0.0-20261107161106-d6eaa50db8bc` | MIT | 上游不打标签，只能依赖伪版本。两个子目录单独授权，随二进制保留声明：`ftoa/LICENSE_LUCENE`（扫描器识别为 `LicenseRef-MIT-Lucent`，朗讯的宽松许可，与 MIT 同类，已登记在[依赖管理规范](../standards/dependency-management.md)第 3 节）、`ftoa/internal/fast/LICENSE_V8`（BSD-3-Clause） |
| `github.com/sony/gobreaker/v2` | v2.4.0 | MIT | 由 script、processor、command 中先合入的服务新增，其余只补使用方 |
| `github.com/dlclark/regexp2/v2` | v2.11.0 | MIT | goja 的间接依赖；`ATTRIB` 注明源自 Go（BSD-3-Clause）与 .NET（MIT）的代码 |
| `github.com/go-sourcemap/sourcemap` | v2.1.3+incompatible | BSD-2-Clause | goja 的间接依赖 |
| `github.com/google/pprof` | v0.0.0-20260802141513-ef3492d7dac3 | Apache-2.0 | goja 的间接依赖，只链接 `profile` 包；版本随工作区同步 |
| `golang.org/x/text`、`golang.org/x/sys` | 以工作区版本为准 | BSD-3-Clause | 已在清单中，补使用方 |

- go-licenses 对 goja 及其依赖运行 `check --disallowed_types=forbidden,restricted` 通过。
- `scripts/third-party-licenses.sh` 需要修改一处：go-licenses 输出的版本不带 `+incompatible`，与 `go list` 的 `v2.1.3+incompatible` 不等，脚本会报「许可证或版本待核对」并失败；比较时去掉该后缀。

### B.5 S5：product 侧的登记

- `configs/product.yaml` 的 `principal_token.keys` 登记 `scriptdev1`（`service: script`，`principal_types: [service]`）。调用方白名单取自代码默认值，该文件不需要写 `internal.callers`。公钥须同时注入，否则 product 拒绝启动；compose 环境变量与 secret、`conf_test.go`、本机环境文档与 Helm `$issuers` 的修改位置见 [product 设计](product.md)第 19.2 节。
- `services/product/conf/conf.go`（P-N-10 先合入时由其完成）：增加 `PermResolveProductScript = "product:productScript:resolve"`，加入 `internalPermissions` 与默认的 `Internal.Callers["script"]`，`validateInternal` 限制它只能授予 `script`。缺少这一步时，在配置中登记该权限码会使 product 校验失败、拒绝启动。`conf_test.go` 同步：默认调用方数量 5 改为 6，增加「授予其他服务」的反例。

### B.6 S5：本机环境与 `.env.example`

- `docs/ops/local-environment.md` 第 5 节端口表增加两行：

  ```markdown
  | script-p0 | 19010 / 19110 | `IOT_SCRIPT_P0_GRPC_PORT` / `IOT_SCRIPT_P0_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC（processor、command、product 调用）/ 管理端口；没有业务 HTTP 端口 |
  | script-p1 | 19011 / 19111 | `IOT_SCRIPT_P1_GRPC_PORT` / `IOT_SCRIPT_P1_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 同上 |
  ```

- `deploy/compose/.env.example`，`IOT_PKI_ADMIN_PORT` 之后增加：

  ```dotenv
  # script-runner 的两个池（demo profile）：内部 gRPC、管理端口（/metrics、/readyz）；没有 HTTP 业务端口
  IOT_SCRIPT_P0_GRPC_PORT=19010
  IOT_SCRIPT_P0_ADMIN_PORT=19110
  IOT_SCRIPT_P1_GRPC_PORT=19011
  IOT_SCRIPT_P1_ADMIN_PORT=19111
  ```

- `docs/ops/local-environment.md` 第 6 节增加 script 的凭据小节：`scriptdev1` 私钥（调用 product），processor、command、product 的公钥；没有数据库、NATS、Valkey 凭据。
- 压测环境中每池 2 个副本，每个容器内存限额 2 GiB，合计 8 GiB，与 TDengine、JetStream 的本机资源一并核算。

### B.7 S5：compose、Makefile、Prometheus 与 Helm

- `deploy/compose/docker-compose.yaml`：服务 `script-p0`、`script-p1`，`read_only`、`cap_drop: [ALL]`、`no-new-privileges`，`mem_limit: 2g`，`cpus: 4`，环境变量 `GOMEMLIMIT=640MiB`、`IOT_SCRIPT_POOL__NAME`；`depends_on` product。
- `Makefile`：`DEMO_IMAGES` 增加 `script`；`IOT_E2E_HTTP_CHECKS` 在 `pki=…` 之后增加：

  ```text
  script-p0=http://$$h:$${IOT_SCRIPT_P0_ADMIN_PORT}/readyz,script-p1=http://$$h:$${IOT_SCRIPT_P1_ADMIN_PORT}/readyz
  ```

- `deploy/observability/prometheus/prometheus.yaml`：抓取任务 `job_name: script`，`dns_sd_configs` 为两个池的服务名，`service` 标签固定为 `script`。现有任务由 DNS 名生成该标签，照用时两个池会得到不同的值。
- `deploy/helm/starling`：服务清单目前是固定的五个名称，一个服务对应一个 Deployment。script 需要按池名列表展开，资源规格独立于 `resources` 默认值（内存限额 2 GiB、CPU 限额 4）。
- 11 份告警 runbook 放在 `docs/ops/runbooks/script/`，文件名见第 15 节；SLO 规格 `deploy/observability/slo/script.yaml` 与告警 `deploy/observability/prometheus/rules/script.rules.yaml`（含两条手写的多窗口燃烧率告警）同批提交。

### B.8 S5：iam 权限目录

按 iam Q9 单独小提交，可与 scheduler 的权限码合并：登记 `script:rawData:decode`、`script:rawData:encode`、`script:payload:transform`、`script:draftScript:run`、`product:productScript:resolve` 并递增 `catalog_version`；`services/iam/internal/data/catalog/catalog_test.go` 的 `catalogPackages` 追加 `iot.script.v1`。内部权限码不上菜单、不进角色模板。
