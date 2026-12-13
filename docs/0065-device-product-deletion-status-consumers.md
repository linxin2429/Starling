# 0065 device：产品删除与状态落库两个消费者（device T3）

| 项目 | 内容 |
|---|---|
| 编号 | 0065 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §5.3、§6.1、§6.4、§6.5、§6.6、§7.3、§10、§12、§13、§15、§17、§19（T3）；[0063](0063-device-skeleton-schema-shared.md)（T1）、[0064](0064-device-devices-secrets-dsl-count.md)（T2）；ADR-0033、ADR-0035；P-N-2 |

## 一、计划

### 1.1 背景与目标

device 设计拆分的 T3：交付两个 durable 消费者。`device-dom-product`（第 6.5 节，P-N-2）在 product 删除产品后核实产品确已不存在，写入不可撤销的产品墓碑，只清理删除前竞态窗口内创建的设备，窗口之前的存量设备保留并告警；`device-status`（第 6.6 节）把 processor 产出的状态事件按 epoch 与状态秩合并写入连接状态，并独立维护激活时间。完成后 G3 的墓碑部分、G4、G7 的 P-N-2 部分在模块内可用，T2 移交的「两个租户持续慢查询时状态事件处理不超时」在本任务验收。

### 1.2 范围

- 做（第 19 节 T3 行）：
  - biz：`connectivity.go`（状态事件、合并规则、激活时间与合并结果解耦的用例）、`connectivity_ports.go`；`product_deleted.go`（核实、删除时间的限定、墓碑、分批清理窗口内设备、保留设备计数）、`product_deleted_ports.go`；`mock/mock_connectivity.go`、`mock/mock_product_deleted.go`（mockgen）。
  - data：`connectivity.go`（设备行 `FOR KEY SHARE`、合并 UPSERT、激活时间条件更新）、`product_deleted.go`（在 T2 的 `ProductStateRepo` 上追加墓碑写入，在 `DeviceRepo` 上追加窗口内设备的按 id 排序加锁与保留设备计数）、`metrics_connectivity.go`（`iot_device_status_events_total`）、`metrics_product_deleted.go`（`iot_device_product_deletions_total`、`iot_device_product_tombstone_retained_devices_total`）。
  - service：`consumer_status.go`、`consumer_product_deleted.go`（解码、ce-type 路由、租户一致性校验、结果映射为 pkg/mq 的确认语义）。
  - server：`register_consumers.go` 替换桩（两个 ConsumerSpec 与 `mq.Consumer` 组件）；`server_integration_test.go` 的 `expectedDurables` 追加两个 durable；新增 `register_consumers_integration_test.go`。
  - 测试：biz 单测（gomock、`clock.NewFake`）、service 单测、data 集成测试（合并 UPSERT 的全部组合与并发、激活时间、状态与删除并发、墓碑与窗口查询）、模块内装配集成测试（状态落库、慢查询期间状态事件不超时、产品删除的三条路径、墓碑下删除设备、建设备与删除事件并发）。
- 不做：T4 分组、T5 导入导出（并行进行）；`device_connectivity` 的批量 UPSERT（D-N-16）；P4 删除 saga；部署、NATS 授权、看板与告警规则（T8）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant N as NATS
  participant S as service 消费者
  participant B as biz 用例
  participant D as data（业务池）
  N->>S: dom.product.product.deleted
  S->>S: ce-type、ce-tenant 与消息体一致、aggregate 与 product_key、ce-time
  S->>B: ProductDeletedUsecase.Handle
  B->>B: VerifyProduct 与 VerifyProductKey（均绕过缓存）：产品仍存在或 product_key 仍属于存活的产品 → unverified（Permanent）；不可用 → retry
  loop 每批 500 台
    B->>D: InTx：墓碑行 FOR UPDATE（首次写墓碑，删除时间限定到 [now − 24h, now]）→ 窗口内设备按 id FOR UPDATE → 整批所在分组按 id FOR UPDATE → deleteLocked → 用量 − n
  end
  B->>D: 只读计数窗口之前的设备 → 保留设备计数
  N->>S: iot.evt.{p}.status.{tenant}.{pid}
  S->>S: ce-type、type=STATUS、subject 租户段 = ce-tenant = tenant_id
  S->>B: ConnectivityUsecase.Apply
  B->>D: InTx：设备行 FOR KEY SHARE → 合并 UPSERT → 需要时写激活时间
```

- **合并规则**在 biz 以纯函数表达（`StatusSupersedes`，epoch × 状态秩），data 的 UPSERT 以同一规则写在 `ON CONFLICT … DO UPDATE … WHERE` 中；集成测试在真实库上对全部组合与 biz 函数对照。
- **激活时间**与合并结果解耦：加锁读到的激活时间为空或晚于事件时间时才执行条件 UPDATE，稳态不写设备行；不改 `revision`（etag 不变）。
- **墓碑清理**复用 T2 的 `deleteLocked`（三种领域事件与审计，操作者 `system:device`，`CAUSE_PRODUCT_DELETED`），每批一个事务，加锁顺序：产品状态行 → 设备行（按 id）→ 整批设备所在的分组（按 id 一次排序）→ 成员与连接状态 → 用量行。幂等以状态实现：墓碑只写一次，重投只删除未删完的部分。
- **消费者参数**按第 6.5、6.6、10 节写为常量：`device-dom-product` MaxDeliver 12、AckWait 30s、HandlerTimeout 24s、BatchSize 2、MaxAckPending 4、并发取 `conf.ProductDeletedConcurrency`；`device-status` 每个 `EVENTS_{p}` 一个 durable，MaxDeliver 20、AckWait 30s、HandlerTimeout 10s、BatchSize 100、MaxAckPending 400、并发取 `conf.StatusConcurrencyPerPartition`。
- **系统主体**：pkg/mq 注入的主体 ID 为 `system:<svc>`，`authz.CreatedBy` 会再加一次前缀；消费者在进入 biz 前改用 `{SERVICE, device, 租户}`，使 `created_by` / `updated_by` 为 `system:device`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `services/device`：新增两个 durable 消费者 |
| API / proto | 无（使用 0057 冻结的契约） |
| 数据库 / 迁移 | 不需要新迁移（表与索引由 T1 建好） |
| 事件契约 | 消费 `dom.product.product.deleted` 与 `iot.evt.*.status.>`；墓碑清理发布 0057 登记的三种设备事件（`CAUSE_PRODUCT_DELETED`、`REASON_DELETED`、`CHANGE_DELETED`） |
| 配置 / 部署 | 无新增配置；NATS 授权与 compose 由 T8 接入 |

### 1.5 风险与回滚

- 墓碑与删除不可逆：写墓碑前向 product 核实产品 ID 与载荷的 `product_key`，删除时间限定在处理时间前 24 小时内，窗口之前的设备只告警；集成测试覆盖伪造事件（产品仍存在、随机 ID 配在用产品的 `product_key`、跨租户）进入 DLQ 或不影响他租户、窗口外的设备保留。
- 状态事件与删除设备并发：以设备行 `FOR KEY SHARE` 与删除的 `FOR UPDATE` 串行化，集成测试覆盖「删除先提交、状态事件等锁后得到 0 行」。
- 共享测试环境中 durable 跨测试复用：装配集成测试只断言本测试库中的结果与按租户可区分的指标。
- 回滚：服务尚未部署，回滚提交即可。

### 1.6 验证方式

- `services/device`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；golangci-lint（两种 build tag）0 问题；`GOWORK=off go mod tidy -diff` 无差异；`go generate` 后 mock 无差异。
- `make docs-lint`。
- 门禁（第 19 节「并行约束」、AGENTS.md §2.4）：提交前在最新 main 上执行 `make test-integration`、`make ci`（由提交者执行，见 2.3）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/device/internal/biz/connectivity.go`、`connectivity_ports.go` | `StatusEvent` 与字段校验、`ConnState.Rank`、`StatusSupersedes`（合并规则）、`ConnectivityUsecase`（`Apply`、`Reject`）；`ConnectivityRepo`、`ConnectivityMetrics` 端口与处理结果常量（mockgen 指令） |
| 新增 | `services/device/internal/biz/product_deleted.go`、`product_deleted_ports.go` | `ProductDeletion` 与字段校验、`ClampProductDeleteTime`、`ProductDeletedUsecase`（按产品 ID 与 `product_key` 核实、逐批写墓碑并删除窗口内设备、保留设备计数）；`DeletedProductVerifier`、`ProductTombstoneRepo`、`ProductDevicesRepo`、`ProductDeletedMetrics` 端口（mockgen 指令） |
| 新增 | `services/device/internal/biz/mock/mock_connectivity.go`、`mock_product_deleted.go` | mockgen 生成 |
| 新增 | `services/device/internal/biz/connectivity_test.go`、`product_deleted_test.go` | biz 单测（gomock、`clock.NewFake`、表驱动） |
| 新增 | `services/device/internal/data/connectivity.go` | `ConnectivityRepo`：设备行 `FOR KEY SHARE`、合并 UPSERT（规则写在 `ON CONFLICT … WHERE`）、激活时间条件 UPDATE |
| 新增 | `services/device/internal/data/product_deleted.go` | 在 T1 的 `ProductCatalog` 上追加 `VerifyProductKey`（绕过缓存按 `ByProductKey` 读取），在 `ProductStateRepo` 上追加 `Tombstone`，在 `DeviceRepo` 上追加 `LockWindowDevices`（子查询按 `idx_device_tenant_id_created_at_id` 取窗口内最早的 limit 台，外层按 id 排序 `FOR UPDATE OF d`）、`LockDeviceGroups`（整批设备所在分组按 id 排序 `FOR UPDATE`）与 `CountRetainedDevices` |
| 新增 | `services/device/internal/data/product_deleted_explain_integration_test.go`、`product_deleted_export_integration_test.go` | 在 T2 的 100 万设备数据集上输出两条设备表查询的 EXPLAIN（PG-37，`IOT_DEVICE_EXPLAIN=1` 时运行，见 2.3） |
| 新增 | `services/device/internal/data/metrics_connectivity.go`、`metrics_product_deleted.go` | `iot_device_status_events_total{result}`；`iot_device_product_deletions_total{result}` 与 `iot_device_product_tombstone_retained_devices_total`（预置全部取值） |
| 新增 | `services/device/internal/data/connectivity_test.go`、`product_deleted_test.go` | 指标、秩表达式与事务外调用的单测 |
| 新增 | `services/device/internal/data/connectivity_integration_test.go`、`product_deleted_integration_test.go` | data 集成测试（见 2.3） |
| 新增 | `services/device/internal/service/consumer_status.go`、`consumer_product_deleted.go`、`consumer_identity.go` | 两个消费者的解码、ce-type 路由、租户一致性校验与确认语义；保留设备的 WARN 日志；消费者改用 `system:device` 主体 |
| 新增 | `services/device/internal/service/consumer_status_test.go`、`consumer_product_deleted_test.go` | service 单测（ce-type 路由、永久错误含 subject 与消息体租户不一致） |
| 修改 | `services/device/server/register_consumers.go` | 替换桩：`device-dom-product` 与 `device-status` 的 ConsumerSpec 与 `mq.Consumer` 组件 |
| 新增 | `services/device/server/register_consumers_integration_test.go` | 模块内装配集成测试（见 2.3） |
| 修改 | `services/device/server/server_integration_test.go` | 只在 `expectedDurables` 追加 `DOMAIN` 的 `device-dom-product` 与 `EVENTS_0..7` 的 `device-status` |
| 修改 | `services/device/internal/biz/device_usecase.go` | `deleteLocked` 只返回 `error`（见 2.2，超出文件归属） |
| 修改 | `docs/design/device.md` | 第 6.1、6.5、6.6、14、15 节补全，第 19 节末尾追加 0065 勘误（见 2.2） |
| 新增 | `docs/0065-device-product-deletion-status-consumers.md` | 本记录 |

### 2.2 与计划及设计的偏差

以下各项已在设计中按实现补全，并在第 19 节末尾登记勘误（「确认登记见改动记录 0065 §2.2」）：

- **超出文件归属**：T2 的 `internal/biz/device_usecase.go` 中 `deleteLocked` 原先返回 `(*Device, error)`，`DeleteDevice` 与本任务的墓碑清理两处调用都不使用删除后的设备，golangci-lint 的 unparam 报告未使用的返回值；改为只返回 `error`，只改签名与两处调用，行为不变（`device_usecase_test.go` 不需要修改）。
- **产品删除事件的输入校验**（第 6.5 节原文未定义）：ce-type 不符时跳过；`ce-tenant` 缺失或与消息体不一致、`aggregate_type` 不是 `product`、`aggregate_id` 非法、`product_key` 不合法、缺少 `ce-time` 都按永久错误进 DLQ，不经核实、不计入 `iot_device_product_deletions_total`。产品状态行不存在时以载荷的 `product_key` 建带墓碑的新行（原文没有说明新行的 `product_key` 从何而来）；本库中该键已被另一产品 ID 的状态行占用时不建行、返回 INTERNAL 重投直至 DLQ。
- **按 `product_key` 核实**（第 6.5 节「核实」、第 14 节 STRIDE「T」）：按产品 ID 核实为 `PRODUCT_NOT_FOUND` 后，再绕过缓存按 `ByProductKey(载荷 product_key)` 核实一次，仍属于存活的产品时计为 `unverified` 并进 DLQ。原文只核实产品 ID，而新行的 `product_key` 取自载荷：伪造的事件可以用随机产品 ID 配上同租户在用、尚未建过设备的产品的 `product_key`，抢先建一行带墓碑的状态行占住唯一键，使该产品此后建设备都返回 INTERNAL、DSL 的 `product_key` 解析到伪造的 ID。按键核实为 `PRODUCT_NOT_FOUND` 时该键只可能属于已删除的产品或从未分配（product 分配、全局唯一且不复用），上一条的 INTERNAL 只在键属于另一个已删除的产品时出现。实现为 T3 的 `data/product_deleted.go` 在 T1 的 `ProductCatalog` 上追加方法，不修改 T1 的文件。
- **墓碑清理的分组加锁**（第 6.1 节）：原文按单台设备查出所在分组并排序加锁，同一批多台设备的分组之间没有全局顺序，两个产品的清理批次可能因分组顺序互等（PG 检测到死锁后中止一方、重投自愈）。改为每批在逐台删除前对整批设备所在的全部未删除分组按 id 一次排序加锁，第 6.1 节加锁顺序表与第 6.5 节时序图同步修改。
- **状态事件的 ce-type**（第 6.6 节时序图）：原文写 ce-type 不符按 Permanent 处理；实现按 MQ-51 ack 并计为 `skipped`（与第 6.5 节一致），时序图改为 ce-type 不符时 skipped、type≠STATUS 与租户不一致时 invalid。
- **状态事件的字段校验与计数**（第 6.6、15 节原文未定义）：状态、epoch、reason 长度与 NUL（PostgreSQL `text` 不接受，否则写入失败会被当作暂时错误重投 20 次后以 max_deliver 进 DLQ、不计入 `invalid`）、协议枚举与事件时间非法时与租户不一致同样计为 `invalid` 并进 DLQ；与已存值相同的 `(epoch, state)` 不写入、计为 `stale`；激活时间的写入不改 `revision`、`updated_at` 与 `updated_by`。
- **`retry` 的口径**（第 15 节）：核实时 product 不可用与清理时 PostgreSQL 失败都计为 `retry`（两者都退避重投）。

设计未定义、由本任务决定的点（不改变设计语义，未登记勘误）：

- **消费者的写入主体**：pkg/mq 注入的系统主体 ID 为 `system:device`，`authz.CreatedBy` 会再加一次前缀得到 `system:system:device`；两个消费者在进入 biz 前把主体换为 `{SERVICE, device, 消息租户}`，`created_by` / `updated_by` 为第 8.2 节约定的 `system:device`。未修改 pkg/mq（其他服务的消费者若写 `created_by` 会遇到同一问题，列入 2.4）。
- **合并规则的表达**：biz 以纯函数 `StatusSupersedes` 表达，data 的 SQL 以 `CASE` 秩表达式实现同一规则；集成测试 `TestConnectivityMergeMatrix` 在真实库上对 27 个组合逐一与 biz 函数对照。
- **事件时间的精度**：biz 把事件时间截断到微秒（与 pgx 写入 `timestamptz` 的精度一致），激活时间的比较不会因纳秒部分发出无效的 UPDATE。
- **删除数的计数时机**：`iot_device_devices_deleted_total{cause="product_deleted"}` 在每批事务提交后计数，处理中途失败时已提交的批次照常计入。
- **消费者参数**：第 6.5、6.6、10 节的 MaxDeliver、AckWait、HandlerTimeout、BatchSize、MaxAckPending 写为 `register_consumers.go` 的常量（第 11 节没有对应配置项）；并发取 T1 `conf` 的 `ProductDeletedConcurrency`、`StatusConcurrencyPerPartition`。
- **装配集成测试的隔离**：durable 在包内共享的 NATS 上跨测试复用，前一个测试未消费完的消息可能由后一个测试的实例处理；断言只针对本测试库的数据、本测试发布的消息（DLQ 按 ce-id 核对）与相对发布前基线的指标增量（等待处理完成时按「不小于」）。

评审处理：

| 发现 | 结论 | 处理 |
|---|---|---|
| major：墓碑新行的 `product_key` 未核实，伪造事件可抢占在用产品的 `product_key`（两条评审意见指向同一问题） | 成立 | biz `verify` 在按 ID 得到 `PRODUCT_NOT_FOUND` 后绕过缓存按 `ByProductKey` 再核实（`DeletedProductVerifier.VerifyProductKey`），属于任何存活的产品都计为 `unverified` 并进 DLQ。没有采用「经缓存、键解析到 `aggregate_id` 时放行」：按 ID 已绕过缓存确认产品不存在，键再解析到它只能是缓存过期，绕过缓存可以去掉这一分支。新增 biz `TestProductDeletedVerify` 的按键用例、server `TestProductDeletedForgedKey`（产品 P 未建设备，随机 ID + P 的键：unverified、进 DLQ、不建状态行，之后在 P 下建设备成功、P 无墓碑）；第 6.5 节、第 14 节 STRIDE「T」、第 19 节勘误与上文 2.2 同步修正 |
| minor：第 6.6 节时序图写 ce-type 不符按 Permanent，与实现（MQ-51 skipped）不一致且未登记 | 成立 | 修改第 6.6 节时序图第 6 步与「字段校验」条，补登第 19 节 0065 勘误与上文 2.2 |
| minor：清理批次逐台按单台设备排序锁分组，批次之间可能死锁 | 成立 | 新增 `ProductDevicesRepo.LockDeviceGroups`：每批在逐台删除前对整批设备所在的未删除分组按 id 一次 `FOR UPDATE`；data `TestLockDeviceGroups` 构造评审中的交叉分布（a1∈g2、a2∈g1、b1∈g1、b2∈g2），断言批次 A 一次锁住两个分组、跳过已删除的分组，批次 B 等锁而不是死锁，两个事务都成功；第 6.1 节加锁顺序表、第 6.5 节时序图与勘误同步修改 |
| minor：reason 含 NUL 时写库失败被当作暂时错误，不计入 `invalid` | 成立 | `StatusEvent.Validate` 拒绝 `reason` 与 `protocol` 中的 NUL（`ErrStatusInvalid`，Permanent、计为 invalid）；`TestStatusEventValidate` 补两个用例；第 6.6 节「字段校验」补写 |
| minor：两条设备表新查询缺少 EXPLAIN（PG-37），`CountRetainedDevices` 注释与实际计划不符 | 成立 | 新增 `TestProductDeletedExplain`（T2 的 100 万设备数据集、应用账号、RLS），计划记入 2.3。实测中原窗口查询（`ORDER BY d.id LIMIT 500`）在大租户上走 `pk_device` 顺序扫描全表再过滤，2.9s，改为子查询按 `idx_device_tenant_id_created_at_id` 从窗口起点范围扫描取前 500 台、外层按 id 排序加锁，2.3ms；计数注释改为「计划由规划器按产品的设备数选择，受业务池语句超时约束」 |
| minor：新仓储与消费者缺少租户隔离测试 | 成立 | 新增 data `TestStatusCrossTenant`（租户 B 携带 A 的设备 ID：ignored，A 的设备没有连接状态行、激活时间为空、revision 与 `updated_at` 不变）与 `TestProductDeletedCrossTenant`（租户 B 以 A 的产品 ID 写墓碑：A 的状态行无墓碑、A 仍可建设备，B 的窗口查询与保留计数看不到 A 的设备，A 的设备未改动） |
| minor：保留设备计数只断言「不小于 2」，未断言软删除设备行的 `updated_by` | 成立 | `TestProductDeletedConsumer` 记录发布前基线，断言保留计数恰好增加 2；对窗口内删除的 3 台设备断言 `device.updated_by = system:device` |
| major：`biz.ProductDeletedUsecase.clean` 在本批不足 500 台时即退出循环，并发 `DeleteDevice` 使外层复核 `deleted_at` 过滤掉部分行时会提前结束并遗漏后续窗口内设备 | 成立 | `clean` 改为仅在本批返回 0 台时结束（与 `data/product_deleted.go` 外层复核约定一致）；`TestProductDeletedCleansInBatches` 改为「500 + 2 + 1 + 0」四批用例验证不足 500 台时不提前退出，`TestProductDeletedCleanFailures/count_retained_failure` 补全收尾空批；`service/consumer_product_deleted_test.go` 补 `missing_ce_time` 用例 |
| minor：记录状态仍为「进行中」，缺少最新 main 上 `make test-integration`、`make ci` 的结果 | 成立 | 已在最新 main（`688c650`）上执行全仓 `make test-integration` 与 `make ci`（结果见 2.3），并在本提交中将状态改为「已完成」 |

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `go test -race -count=1 -shuffle=on ./...`（services/device） | 通过：conf、biz、data、migrations、service、server |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...`（services/device） | 0 issues |
| `GOWORK=off go mod tidy -diff`（services/device） | 无差异（没有新增依赖） |
| `go generate ./...`（internal/biz，PATH 含 `.cache/tools/bin`） | 两个 mock 重新生成后无差异 |
| `IOT_DEVICE_EXPLAIN=1 go test -tags integration -count=1 -run TestProductDeletedExplain ./internal/data/` | 通过，计划见下文 |
| `make test-integration`（全仓，基于最新 main `688c650`） | 通过（退出码 0）：api、apps/iotctl、pkg、protocol、sdk/device-go、services/apigw、services/device、services/iam、services/product、test 共 10 个模块，87 个包 ok；services/device 的 data 13.7s、migrations 1.0s、server 131.0s（含 T1、T2 与本任务新增用例） |
| `make ci`（全仓，基于最新 main `688c650`，含 `lint`、`docs-lint`、`test`、`test-scripts`、`cover-check`、`cover-diff`、`secrets`） | 通过（退出码 0）：全部 11 个模块（含 tools）golangci-lint 0 issues，`lint-proto`（buf lint / format、api-linter、reason 唯一性）、模块架构检查、actionlint、`lint-tidy` 通过；`docs-lint`（markdownlint 217 个文件 0 issues、295 个 Mermaid 图校验通过、改动记录与 ADR 命名编号检查通过）；全仓 `-race -shuffle=on` 单测通过；脚本自测 17 项通过；gitleaks no leaks found |
| 变更行覆盖率（`make ci` 的 `cover-diff`，`BASE=main`，基线 `688c650`，合并全仓单测与上一行 `make test-integration` 的覆盖率） | 92.32%（421/456，要求 ≥ 80%）；`biz/connectivity.go`、`biz/product_deleted.go`、`service/consumer_*.go`、`data/metrics_*.go` 均为 100%，未覆盖的是数据库错误分支与装配中指标注册、消费者构造失败分支 |
| 覆盖率门禁（`make ci` 的 `cover-check`） | `services/device/internal/biz/` 94.68%（694/733，要求 ≥ 70%）；`pkg/` 96.47%、`protocol/` 98.89%、`apigw` 98.99%、`iam` 98.26%、`product` 95.40% |

新增集成用例：

| 用例 | 内容 |
|---|---|
| data `TestConnectivityMergeMatrix` | 已存 (5, s1) × 事件 (4/5/6, s2) 的 27 个组合，UPSERT 是否生效与 `biz.StatusSupersedes` 一致 |
| data `TestConnectivityConcurrentOutOfOrder` | 5 轮，每轮 9 种 (epoch, state) 各重投一次、打乱后 18 个事务并发写入：最终为 (3, offline)，激活时间为最早的事件时间，revision 不变 |
| data `TestActivateTimeDecoupled` | 同 epoch OFFLINE 先到、ONLINE 后到为离线且激活时间非空；更早的事件使激活时间提前、更晚的不推后；revision 与 `updated_at` 不变；不存在的设备为 ignored |
| data `TestStatusSerializesWithDelete` | 删除先持锁：状态事件等锁后为 ignored，没有连接状态行、激活时间为空；状态事件先持 `FOR KEY SHARE`：删除等锁，随后删除连接状态行 |
| data `TestTombstone`、`TestTombstoneWaitsForCreate`、`TestWindowDevicesAndRetained` | 无状态行时直接建墓碑行、墓碑只写一次、已有行写墓碑后建设备看到墓碑、`product_key` 被占用时 INTERNAL 且不建行；墓碑事务等待建设备的 `FOR SHARE`，提交前创建的设备在窗口内；窗口查询按 id 升序、受 limit 约束、排除已删除与其他产品，保留计数含恰在窗口起点的设备 |
| data `TestLockDeviceGroups` | 同一租户两个产品的清理批次，设备交叉分布在两个分组：批次 A 一次锁住两个分组（不锁已删除的分组），批次 B 等锁而不死锁，两个事务都成功，分组的 `member_count` 归零 |
| data `TestStatusCrossTenant`、`TestProductDeletedCrossTenant` | 租户隔离：租户 B 携带 A 的设备 ID 的状态事件为 ignored，A 的设备不写连接状态与激活时间；租户 B 以 A 的产品 ID 写墓碑只建 B 自己的行，A 仍可建设备，B 的窗口查询与保留计数看不到 A 的设备 |
| data `TestProductDeletedExplain` | `IOT_DEVICE_EXPLAIN=1` 时在 100 万设备数据集上输出 EXPLAIN（见下文） |
| server `TestStatusConsumer` | 合成事件经 `device-status` 落库：OFFLINE 后设备为离线且已激活，同 epoch 晚到的 ONLINE 计为 stale 但激活时间提前，etag 不变，新 epoch 覆盖，`updated_by` 为 `system:device`；不存在的设备计为 ignored；消息体租户与 ce-tenant 不一致计为 invalid 并进入 `dlq.device.device-status` |
| server `TestStatusUnderSlowQueries` | 两个租户各 15 万台、各 3 个并发持续发出慢查询（查询池 4 个连接，每租户 2 个名额）时，第三个租户 10 个状态事件逐个在 HandlerTimeout（10s）内落库，`device-status` 没有 nak 与 max_deliver 死信；一次运行中最长落库耗时约 24ms，慢查询租户成功 20 次、`RATE_LIMITED` 10 次 |
| server `TestProductDeletedConsumer` | 伪造事件（产品仍存在）计为 unverified、进入 DLQ、不写墓碑；产品删除后写墓碑，3 台窗口内设备被删除（无密文，`updated_by` 为 `system:device`，`CAUSE_PRODUCT_DELETED`、操作者 device，`access_revoked` 与审计各 3 条，用量减 3），2 台窗口之前的设备保留，保留计数恰好增加 2；之后建设备返回 `DEVICE_PRODUCT_NOT_FOUND`；墓碑产品下 `DeleteDevice` 删除保留设备成功（`CAUSE_USER`、`access_revoked`、用量逐台减 1）；重投删除事件后保留设备计数不变、不重复删除 |
| server `TestProductDeletedForgedKey` | 产品 P 在用、未建过设备：随机产品 ID 配 P 的 `product_key` 的删除事件计为 unverified、进入 DLQ、租户下没有产品状态行；之后在 P 下建设备成功、P 无墓碑 |
| server `TestProductDeletionRacesCreate` | 3 个并发持续建设备（产品缓存仍认为产品存在）时处理删除事件：一次运行中成功 51 台、`DEVICE_PRODUCT_NOT_FOUND` 27 次，处理完成后该产品下没有未删除的设备，成功创建的设备都被删除，用量归零 |
| server `TestComponentsOutboxRelayAndBroadcasts`（T1） | `expectedDurables` 追加后断言 `DOMAIN` 的 `device-dom-product` 与 `EVENTS_0..7` 的 `device-status` 已创建 |

EXPLAIN（PG-37）：`IOT_DEVICE_EXPLAIN=1 go test -tags integration -run TestProductDeletedExplain ./internal/data/`，PostgreSQL 17.11，T2 的 `explainSeed` 数据集（大租户 100 万台、20 个产品各 5 万台，另有小租户），应用账号在 `FORCE ROW LEVEL SECURITY` 下执行，数据写入后 ANALYZE，limit 500：

| 查询 | 场景 | 计划 | 耗时 |
|---|---|---|---|
| 窗口加锁 | 大租户产品 3（5 万台，窗口内 200 台） | 子查询 `Index Scan using idx_device_tenant_id_created_at_id`（`Index Cond: tenant_id, created_at > since`，`Filter: product_id`，过滤掉 3800 行）→ `Limit` → `HashAggregate` → `pk_device` 嵌套循环取回 200 行 → 左连接 `uk_device_connectivity_tenant_id_device_id` → `Sort d.id` → `LockRows` | 2.3 ms（Buffers hit 1778、read 169） |
| 窗口加锁 | 大租户不存在的产品 | 子查询改走 `uk_device_tenant_id_product_id_name`，0 行 | 0.09 ms |
| 窗口加锁 | 小租户单产品（2000 台，全部在窗口之前） | 子查询 `idx_device_tenant_id_created_at_id`，0 行 | 0.06 ms |
| 保留设备计数 | 大租户产品 3（窗口之前 4.98 万台） | `Index Scan using uk_device_tenant_id_product_id_name`（`Index Cond: tenant_id, product_id`，`Filter: created_at <= since`）→ `Aggregate` | 83 ms（冷缓存，read 28438） |
| 保留设备计数 | 大租户不存在的产品 | 同上，0 行 | 0.02 ms |
| 保留设备计数 | 小租户单产品（2000 台） | 同上 | 0.6 ms |

- 原窗口查询写成 `… WHERE product_id = ? AND created_at > ? ORDER BY d.id LIMIT 500 FOR UPDATE`：同一数据集上规划器选择按 `pk_device` 顺序扫描、逐行过滤（`Rows Removed by Filter: 1999800`），UUIDv7 的窗口内设备 id 最大、最后才遇到，2.9 s。改为子查询按 `(created_at, id)` 从窗口起点范围扫描取前 limit 台、外层按 id 排序加锁，代价只与租户在窗口内创建的设备数有关（窗口最长 24 小时 + 5 分钟）。
- 保留设备计数的计划由规划器按产品的设备数选择：本数据集上是 `uk_device_tenant_id_product_id_name` 范围扫描；评审在单产品 100 万台的数据上得到并行顺序扫描约 75 ms。两者都远低于业务池 5 s 的语句超时，每个删除事件只执行一次（只读事务），不另建索引。

验收逐条：

| T3 验收 | 实现与测试 |
|---|---|
| G4：乱序、重复、同 epoch 内各种到达顺序的最终状态与规则一致（表驱动 + 并发） | `TestStatusSupersedes`、`TestStatusMergeOrderIndependent`（全部排列 + 重投）、`TestConnectivityMergeMatrix`、`TestConnectivityConcurrentOutOfOrder` |
| G4：同 epoch 的 OFFLINE 先到、ONLINE 后到时状态为离线且激活时间非空 | `TestActivateTimeDecoupled`、`TestStatusConsumer`、biz `TestConnectivityApply/stale_still_activates` |
| G4：状态事件与删除设备并发时不留下连接状态行 | `TestStatusSerializesWithDelete`（两种顺序） |
| G4：状态更新不改变设备 etag | `TestActivateTimeDecoupled`（revision、`updated_at`）、`TestStatusConsumer`（经 gRPC 的 etag） |
| 两个租户持续发出慢查询时状态事件处理不超时（第 13 节） | `TestStatusUnderSlowQueries` |
| G3 墓碑部分：产品已有墓碑时 `DeleteDevice` 成功，发布 `device.deleted`（`CAUSE_USER`）与 `access_revoked`，用量减 1，保留设备计数不再增长 | `TestProductDeletedConsumer` 后半段 |
| G7 的 P-N-2 部分：并发「建设备 / 处理删除事件」后没有挂在墓碑产品下的新设备 | `TestProductDeletionRacesCreate`、`TestTombstoneWaitsForCreate` |
| 早于窗口的设备不被删除并计数 | `TestProductDeletedConsumer`、`TestWindowDevicesAndRetained`、biz `TestProductDeletedCleansInBatches`、service `TestProductDeletedConsumerCleans`（WARN 日志） |
| 伪造事件不产生墓碑、进入 DLQ | `TestProductDeletedConsumer` 前半段、`TestProductDeletedForgedKey`、biz `TestProductDeletedVerify`、service `TestProductDeletedConsumerPermanent` |
| 删除时间的限定 | biz `TestClampProductDeleteTime`、`TestProductDeletedCleansInBatches`（48 小时前的 ce-time 限定到 24 小时前） |
| 按设备 id 排序加锁、分批（500 台一个事务） | `TestWindowDevicesAndRetained`、`TestLockDeviceGroups`、biz `TestProductDeletedCleansInBatches`（500 + 2 + 1 + 0 四个事务，不足 500 台不提前结束、空批终止）、`TestProductDeletedCleanFailures` |
| 租户一致性校验 | service `TestStatusConsumerPermanent`（subject 租户段、ce-tenant、消息体）、`TestProductDeletedConsumerPermanent`、server `TestStatusConsumer`；data `TestStatusCrossTenant`、`TestProductDeletedCrossTenant` |
| 两个 durable 的 ConsumerSpec 与创建；`server_integration_test` 断言 | `register_consumers.go`；`TestComponentsOutboxRelayAndBroadcasts` |
| 指标与预置 | data `TestConnectivityMetrics`、`TestProductDeletedMetrics`；server 用例按指标判定处理完成 |

### 2.4 遗留问题与后续事项

- pkg/mq 为消费者注入的系统主体 ID 是 `system:<svc>`，与 `authz.CreatedBy` 的前缀约定重复；device 在 service 层替换主体。其他服务的消费者需要写 `created_by` 时会遇到同一问题，建议另立改动记录统一（pkg/mq 改为服务名，或 `authz.CreatedBy` 识别已带前缀的 ID）。
- T8：NATS 授权中 `device-dom-product`、`device-status` 两个 durable 的 `CONSUMER.CREATE` 等权限、`IotDeviceStatusInvalid`、`IotDeviceProductDeleteUnverified`、`IotDeviceRetainedUnderDeletedProduct`、`IotDeviceStatusStaleSpike` 告警规则与 runbook（第 15 节），以及 `test/integration/device` 的「合成状态事件 → 查询状态 → 产品删除事件」场景。
- D-N-16：状态尖峰下 `device_connectivity` 的批量 UPSERT 与索引膨胀的压测仍按原计划在 P2。
