---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0012 脚本执行隔离（script-runner）

## 背景与问题

租户可以上传多种脚本：

- 数据解析脚本：把透传的二进制或自定义格式解码成物模型 JSON，或把下行指令编码成设备格式（设计文档 §5.2「透传」）。
- 数据转发中的转换脚本（rule）。
- 泛化 TCP / UDP 接入中的脚本拆包与 JS 插件（connector-tcp）。

这些脚本都是**不可信代码**。平台使用的 JS 引擎 goja 是纯 Go 实现，但**没有内存上限**（设计文档 §0）。一个恶意或有缺陷的脚本（创建超大数组、死循环）就能耗尽所在进程的内存和 CPU。如果脚本在 processor 这类热路径进程中执行，一个租户就能拖垮所有租户的数据链路。

问题：租户脚本在哪里执行、如何限制资源，才能把影响控制在单个租户之内？

## 决策驱动因素

- 隔离：故障影响范围限制在单个租户（或单个租户池）内。
- 保护热路径：connector、processor 不受脚本故障影响。
- 资源限制：时间、内存、脚本与输入输出大小都有上限。
- 纯 Go：满足 `CGO_ENABLED=0` 与 distroless 镜像。
- 用户习惯：国内设备厂商习惯用 JavaScript 编写解析脚本。
- 吞吐：批量调用，摊薄跨进程开销。
- 可观测、可熔断：异常脚本能被识别、隔离并告警。

## 备选方案

- 独立的 script-runner 服务（进程隔离，按租户分池）
- 在 processor / connector 中内嵌 goja
- WASM 沙箱（wazero，配合编译成 WASM 的 JS 引擎）
- 通过 cgo 使用 V8 isolate
- Lua（gopher-lua）
- 每个租户一个进程

## 决策结果

选择：「独立的 script-runner 服务（进程隔离，按租户分池）」，因为在 goja 没有内存上限的前提下，只有进程级隔离能可靠地限制一个租户造成的影响，同时保持纯 Go 和 JavaScript 的用户习惯。

落地约定：

1. **唯一执行点**：租户脚本只能在 script-runner（`script` 服务）中执行；其他服务**禁止**内嵌执行用户脚本（AGENTS.md §8）。processor、rule、connector 通过 gRPC 批量接口调用 decode / encode / transform。
2. **按租户分池**：script-runner 的部署单元按租户哈希分组，一个租户的失控脚本只影响所在的池；大客户可以分配专属池。
3. **执行加固**：
   - 内建函数加固：不提供文件、网络、进程等宿主能力，只暴露白名单辅助函数。
   - 超时：用 goja 的 `Interrupt` 中断执行。
   - 大小上限：限制脚本大小与单次输入输出大小。
   - 预编译：按脚本版本预编译并缓存。
4. **资源上限与熔断**：
   - 容器内存限制配合 `GOMEMLIMIT`，并限制每个租户的并发。
   - 超时、OOM 或连续失败时，按租户 × 脚本熔断（gobreaker），并触发平台告警。
   - 调用方把该租户的消息标记为处理失败（进入 DLQ 或保留原始报文），不阻塞其他租户。
5. **内置拆包优先**：connector-tcp 的分隔符、定长、长度字段拆包器在进程内实现，只有自定义拆包才调用脚本。
6. **表达式不是脚本**：规则条件使用 expr-lang 在 rule-eval 进程内执行，必须设置 MaxNodes 与内存预算（ADR-0016）。
7. **边缘例外**：edge-agent 在客户自有的边缘设备上本地运行 goja（边缘规则、驱动插件），资源属于设备所有者；仍然必须设置超时与大小上限。

批量解码调用：

```mermaid
sequenceDiagram
  participant P as processor
  participant S as script-runner（租户池）
  participant G as goja 运行时
  P->>S: DecodeBatch（同租户、同脚本版本，N 条）
  S->>S: 检查熔断状态与租户并发配额
  loop 每条消息
    S->>G: 执行 decode（超时由 Interrupt 中断）
    G-->>S: 结果或错误
  end
  S-->>P: 批量结果（逐条成功或失败原因）
  Note over P,S: 超时、OOM 或连续失败触发熔断，processor 标记该租户消息解码失败并告警
```

### 影响

**正面**

- 一个租户的脚本故障最多影响所在的租户池，connector 和 processor 不受影响。
- 资源按租户计量和限制，熔断与告警集中在一处实现。
- 脚本池可以独立扩缩，与主链路容量规划解耦。
- 加固逻辑只在一个服务中维护，审计面小。

**负面**

- 多一次网络往返与序列化开销。缓解：批量调用；本机基线要求处理延迟 P99 < 1s，需要在压测中确认。
- 需要单独规划脚本池容量，并维护 gRPC 批量接口的契约。
- 批次中部分成功、部分失败的处理更复杂。
- goja 的执行性能有限，重计算脚本需要限流，或改用内置能力。

### 确认方式

- P2 验收：「脚本资源耗尽时被隔离」（设计文档 §10）。
- 安全测试：脚本沙箱用例（设计文档 §11），包括死循环、超大内存分配、访问宿主能力。
- 评审：除 `services/script` 与 `apps/edge-agent` 外不得引用 goja。后续可以用 depguard 规则自动化这项检查（需要单独的改动记录）。

### 复审条件

- 出现成熟、能硬性限制内存的纯 Go JS 执行方案（例如经 WASM 运行的 JS 引擎）时，评估替换 goja。

## 各方案优缺点

### 独立 script-runner 服务（选中）

- 优点：进程级隔离、按租户分池、集中加固与熔断、纯 Go。
- 缺点：多一跳网络开销；需要单独做容量规划。

### 在 processor / connector 中内嵌 goja

- 优点：实现最简单，没有网络开销。
- 缺点：goja 没有内存上限，单个租户的脚本可能导致热路径进程 OOM，影响全部租户；违反 AGENTS.md §8 安全红线。
- 否决理由：隔离性不可接受。

### WASM 沙箱（wazero）

- 优点：可以硬性限制内存，执行可中断；wazero 是纯 Go 实现。
- 缺点：租户写的是 JavaScript，需要把 JS 引擎（如 QuickJS）编译成 WASM 再运行，性能和调试体验较差，工具链复杂。
- 否决理由：当前成本高于收益，保留为后续演进方向。

### V8 isolate（cgo）

- 优点：性能高，isolate 支持堆大小限制。
- 缺点：依赖 cgo，违反 `CGO_ENABLED=0` 与 distroless 静态镜像约定；二进制体积大，构建与升级复杂。
- 否决理由：违反构建约束。

### Lua（gopher-lua）

- 优点：轻量，嵌入简单。
- 缺点：同样没有硬性内存上限；不符合设备厂商使用 JavaScript 的习惯。
- 否决理由：既没有解决隔离问题，又提高了使用门槛。

### 每个租户一个进程

- 优点：隔离最彻底。
- 缺点：租户数量多，进程与调度成本过高，资源利用率低。
- 否决理由：成本不可接受；按租户哈希分池加大客户专属池可以取得平衡。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§2、§4、§5.11、§10、§12
- 仓库约定：[AGENTS.md](../../AGENTS.md) §8（安全红线）
- 规范：[安全规范](../standards/security.md)、[测试规范](../standards/testing.md)
- 相关 ADR：[ADR-0016 规则与告警统一运行时](0016-unified-rule-engine-runtime.md)、[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
