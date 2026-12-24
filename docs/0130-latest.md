# 0130 设备最新值缓存

| 项目 | 内容 |
|---|---|
| 编号 | 0130 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/data-plane.md) T2-7、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 T2-7 的验收要求，为 P2 核心数据链路交付设备最新值缓存。

### 1.2 范围

新增 `pkg/latest` 及配套测试。data 服务负责回填调度、TDengine 补齐与不可用时的熔断和恢复。

### 1.3 方案要点

- 按租户和设备构造键，属性值保存为采样毫秒和 protobuf 字节。Lua 逐属性按采样时间比较，相等时覆盖，键的有效期为 30 天。
- 回填沿用合并规则，只有回填成功才写 `@backfilled`。读取区分缺失与已确认空集，过滤保留字段。
- 分片可写探测使用同一 hash tag 的独立短期键，区分整分片不可写与单键数据错误。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | pkg/latest |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | Valkey 的 `iot:dp:*` 由 writer 写入，data-api 只读，无 SQL 迁移 |

### 1.5 风险与回滚

错误标记可能让读侧跳过补齐。验证乱序、并发和空回填，故障时停止使用标记并按 data 服务的方案从时序库重建，不改动时序数据。

### 1.6 验证方式

Valkey 核对乱序、并发与缺失，补编解码测试。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0130-latest.md` | 本记录 |
| 新增 | `pkg/latest/writer.go` | 按采样时间在 Lua 中逐属性合并、原子写回填标记并续期，提供同槽探测，保留底层故障 |
| 新增 | `pkg/latest/reader.go` | 单设备按属性读取及多设备流水线，区分未回填、空结果和损坏数据 |
| 新增 | `pkg/latest/latest_test.go` | 单元测试及取值解码 fuzz |
| 新增 | `pkg/latest/latest_integration_test.go` | 真实 Cluster 槽位、并发上报与回填、ACL、内存与只读故障测试 |

### 2.2 与计划的偏差

无范围偏差。标记时间取同一条 Lua 内的 Valkey 服务器时间。缺失或格式错误的标记都按未完成处理。依赖均来自 `pkg` 现有模块清单。

### 2.3 验证结果

在 `pkg` 目录执行以下命令。

- `go test -race -count=1 -shuffle=on -cover ./latest` 与增加 `-tags integration` 的同一命令均通过，语句覆盖率均为 100.0%。
- 单节点 Cluster 中用 `CLUSTER KEYSLOT` 核对探测键和数据键同槽，64 次交错提交后各属性分别保留采样时间最大的值。同一毫秒后写覆盖，空回填可区分未回填。
- 在独立 Valkey 容器设置 `maxmemory=1` 和切换只读副本，两种情况下 PING 仍成功，写入与探测均返回 `ErrUnavailable`，恢复后探测成功。只读账号可查快照、不能写入。
- `go test -run='^$' -fuzz=FuzzDecodeValue -fuzztime=8s ./latest` 通过，执行 50,814 次。
- `golangci-lint run --allow-parallel-runners ./latest` 与增加 `--build-tags integration` 的同一命令均无告警。
- 首轮全仓验证时，另两个包的产品客户端超时断言和脚本分批测试在高负载下失败。修正见 0176，最新值代码保持不变。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

本库不判定 TDengine 的回填前置条件。data-writer 须等相应分区的写入确认水位到达、全部应查库成功读取后再调用 `MarkBackfilled`。本次单节点 Cluster 检查覆盖哈希槽和命令执行，跨节点故障切换由部署演练验证。
