# 0052 product：Topic 类（product T4）

| 项目 | 内容 |
|---|---|
| 编号 | 0052 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) G5、D4、D6、D14、D16、§7.1、§8.2、§9.1、§9.5、§10、§14、§17、§19（T4）；[设备协议](protocol/device-protocol-v1.md) §3.3；[0046](0046-product-design-and-contracts.md)；[0047](0047-protocol-tsl-topic.md)；[0050](0050-product-category-and-product.md)；ADR-0028、ADR-0033 |

## 一、计划

### 1.1 背景与目标

product 设计第 19 节拆分的 T4：在 T1 的表结构与 T2 的产品、模型之上实现 `TopicClassService` 的五个方法（Get / List / Create / Update / DeleteTopicClass）。规则由 `protocol/topic.ValidateUserClass` 判定（设备协议 §3.3）；已发布产品只允许新增 Topic 类；每产品最多 50 个（创建事务内锁产品行后计数）；任何变更都递增产品 `revision` 并发布 `product.changed`（`TOPIC_CLASSES_CHANGED`），写审计。

### 1.2 范围

- 做：
  - biz：`topic_class.go`（领域类型与用例）、`topic_class_ports.go`（仓储与指标端口，mockgen 生成 `mock/mock_topic_class.go`）。
  - data：`topic_class.go`（仓储：读取、按 path 升序列出、计数、插入（path 唯一约束翻译为 `TOPIC_CLASS_PATH_DUPLICATED`）、条件更新、删除、递增产品 revision）。
  - service：`topic_class_service.go`、`convert_topic_class.go`（资源名解析、掩码、proto 转换、审计值编码注册）。
  - server：`register_topic_class.go` 替换 T1 桩；`server_integration_test.go` 的 `implemented()` 追加 `TopicClassService`。
  - 测试：biz 表驱动单测（协议 §3.3 每条规则一个用例、配额边界、已发布产品只允许新增、etag、无变化幂等、事件与审计、加锁顺序）；service 单测与资源名解析 fuzz；data 集成测试（往返、path 唯一约束翻译、RLS 与 BOLA、配额边界并发不超额、删除产品与创建 Topic 类交错）；server 装配集成测试（G5 经 gRPC 走通、跨产品子资源名、他租户 BOLA、outbox 与 revision）。
- 不做：`ResolveProductConfig` 中的 Topic 类（T5）；apigw 与 iam 目录（T6）；部署与 e2e（T7）；解析脚本绑定（P2，P-N-10）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant S as service（TopicClassService）
  participant B as biz（TopicClassUsecase）
  participant T as protocol/topic
  participant D as data（事务内）
  S->>B: Create（产品、path、access、描述）
  B->>B: path、access 必填
  B->>D: SELECT product … FOR UPDATE（D6）
  B->>T: ValidateUserClass(productKey, path, access)
  B->>D: 计数（≥ 50 返回 QUOTA_EXCEEDED）
  B->>D: 插入 Topic 类（path 重复返回 TOPIC_CLASS_PATH_DUPLICATED）
  B->>D: 产品 revision + 1
  B->>D: outbox：product.changed（TOPIC_CLASSES_CHANGED）、audit.product.topic_class.created
```

- **加锁顺序**（D6）：Create / Update / Delete 都先 `SELECT product … FOR UPDATE`，再读写 Topic 类，最后递增产品 `revision`（同一行，已持锁）；Topic 类不涉及租户用量行。产品行锁使同一产品的 Topic 类写入串行化，配额计数因此不会超额；被删除的产品在等锁后不再满足 `deleted_at IS NULL`，创建返回 `PRODUCT_NOT_FOUND`。
- **规则**：创建时 path、access 必填（缺失返回 `INVALID_ARGUMENT`，`field.topic_class.*`）；`ValidateUserClass` 失败返回 `TOPIC_CLASS_INVALID`（metadata `rule`）。更新 access 时以新 access 重新校验（订阅类改为发布类时，含通配符的 path 被拒）。
- **已发布产品**（D4、§7.1、§9.5、`errors.proto`）：只允许新增 Topic 类；对已有 Topic 类的任何修改（合并后有字段变化，含只改描述）与删除都返回 `PRODUCT_PUBLISHED_IMMUTABLE`（metadata `field`：修改为 `topic_class.{首个变化的字段}`，即 `topic_class.access` 或 `topic_class.description`；删除为 `topic_classes`）；合并后没有变化的更新照常幂等返回当前值。
- **配额**：50 为协议常量（设备协议 §3.3），在锁定产品行后计数，超出返回 `QUOTA_EXCEEDED`（`topic_classes_per_product`），并计入 `iot_product_quota_rejections_total`。
- **幂等**：更新后与当前相同时返回当前值（不写库、不发事件、不审计）。etag 为 Topic 类的 `revision`。
- **事件与审计**：产品 `revision` 加 1 后发布 `product.changed`（`TOPIC_CLASSES_CHANGED`，`aggregate_version` 为新 revision）；审计实体 `topic_class`，动作 `created` / `updated` / `deleted`，前后值为 `TopicClass` 的 API 表示。
- **读取与 BOLA**：Get / List 在快照中先读产品（他租户或已删除返回 `PRODUCT_NOT_FOUND`），再按「租户 + 产品 + ID」读取 Topic 类（子资源不属于该产品返回 `TOPIC_CLASS_NOT_FOUND`）；List 按 path 升序返回全部（≤ 50，不分页）。响应的 `topic` 为 `UserTopicTemplate(productKey, path)`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product：`TopicClassService` 由桩替换为真实实现 |
| API / proto | 无（使用 0046 冻结的 proto） |
| 数据库 / 迁移 | 无新迁移；开始写入 `product_topic_class`，Topic 类变更递增产品 `revision` |
| 事件契约 | 开始发布 `product.changed`（`TOPIC_CLASSES_CHANGED`）与 `audit.product.topic_class.*`（契约 0046 已登记） |
| 配置 / 部署 | 无（配额 50 为协议常量） |

### 1.5 风险与回滚

- Topic 类变更与物模型发布都锁产品行，同一产品的写入串行，单产品写入频率低，不构成瓶颈。
- 回滚：服务尚未部署，回滚本提交即恢复为桩。

### 1.6 验证方式

- `services/product`：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`；`golangci-lint run --build-tags integration ./...`；service 资源名解析 fuzz 运行 ≥ 60s。
- 门禁阶段：`make ci`、`make test-integration`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/product/internal/biz/topic_class.go` | 领域类型（`TopicClass`、`TopicAccess`、资源名、`MaxTopicClassesPerProduct = 50`）与 `TopicClassUsecase`：Get / List（快照内先读产品）、Create（必填、锁产品行、`ValidateUserClass`、计数配额、插入）、Update（掩码合并、已发布产品有字段变化即被拒、改 access 时重新校验、无变化幂等）、Delete（已发布被拒）；变更后递增产品 revision、发布 `product.changed`（`TOPIC_CLASSES_CHANGED`）并写审计 |
| 新增 | `services/product/internal/biz/topic_class_ports.go` | `TopicClassRepo`（含 `TouchProduct`）、`TopicClassMetrics`（含 mockgen 指令） |
| 新增 | `services/product/internal/biz/mock/mock_topic_class.go` | `make gogen` 生成 |
| 新增 | `services/product/internal/biz/topic_class_test.go` | 表驱动单测：设备协议 §3.3 每条规则一个用例（空层级、非法字符、单级超长、超过 5 级、总长超过 150 字节、发布类与发布订阅类使用通配符、# 不在末级、未知权限）与 150 字节 / 5 级 / 订阅类通配符的边界；第 51 个超出配额并计数；已发布产品可新增，改 access、改描述、同时改两者（先于规则校验被拒）与删除都被拒并核对 metadata `field`；订阅类改为发布类时通配符被拒；etag；无变化（已发布同样适用）与空掩码不写库；必填校验在事务之前；加锁与写入顺序（gomock.InOrder）；事件、审计内容；依赖失败时不继续发布事件或写审计；读取（成功、他租户、子资源不属于产品、仓储失败）。多场景均为用例切片加 `t.Run` 子测试 |
| 新增 | `services/product/internal/data/topic_class.go` | `TopicClassRepo`：查询都带 `tenant_id` 与 `product_id` 条件；按 path 升序列出；path 唯一约束翻译为 `TOPIC_CLASS_PATH_DUPLICATED`（metadata `path`）；revision 条件更新；删除；`TouchProduct` 复用产品仓储的 `update` |
| 新增 | `services/product/internal/data/topic_class_test.go` | 事务外调用返回 `errNotInTx`；驱动错误原样包装返回 |
| 新增 | `services/product/internal/data/topic_class_integration_test.go` | 仓储往返、path 唯一约束翻译与事务回滚、不同产品可同名、子资源必须属于路径中的产品、他租户与「省略租户条件仍被 RLS 隔离」；经用例的创建 / 更新 / 删除与 revision、`product.changed`、审计；已发布产品只允许新增（改 access、改描述、删除被拒且不写库、无事件）；配额边界并发（已有 48 个时并发 8 个只成功 2 个，总数恰为 50，拒绝计数 6）；删除产品持锁期间创建 Topic 类等锁，删除提交后返回 `PRODUCT_NOT_FOUND` 且无写入（测试启动的 goroutine 以 `t.Context()` 取消为退出信号） |
| 新增 | `services/product/internal/service/convert_topic_class.go` | 资源名解析（格式不符返回 `TOPIC_CLASS_NOT_FOUND`）、权限枚举对照、proto 转换（`topic` 为模板）、审计值编码注册、掩码规范化（只接受 access、description） |
| 新增 | `services/product/internal/service/topic_class_service.go` | `TopicClassService` 五个方法 |
| 新增 | `services/product/internal/service/topic_class_service_test.go` | 服务单测（转换、非法资源名、未认证、ACCESS_UNSPECIFIED 视为未提供、省略掩码 / 显式掩码 / `*`、非法掩码与 etag、权限枚举一一对应、审计编码）与 `FuzzTopicClassParseName` |
| 修改 | `services/product/server/register_topic_class.go` | 替换 T1 桩为真实装配，注册 Topic 类审计值编码 |
| 新增 | `services/product/server/register_topic_class_integration_test.go` | 经 gRPC 走通 G5：规则（protovalidate 与 `rule`）、path 重复、读取与列表、etag、跨产品子资源名、他租户 BOLA（属主数据、revision 与 outbox 不变）、已发布只允许新增（改 access、改描述、删除被拒）与撤销发布后删除、第 51 个超出配额；outbox 中 `product.changed` 与审计计数、配额拒绝指标 |
| 修改 | `services/product/server/server_integration_test.go` | `implemented()` 追加 `TopicClassService` |
| 修改 | `services/apigw/internal/biz/tenant_state_test.go`、`services/apigw/internal/biz/revocation_test.go` | 门禁中发现的偶发失败修复（见 2.2）：等到 `_synced` 后，先用 `waitRebuilds` 等重建结果指标，再核对次数（共 4 处） |
| 新增 | `docs/0052-product-topic-class.md` | 本记录 |

### 2.2 与计划及设计的偏差

- **`PRODUCT_PUBLISHED_IMMUTABLE` 的 metadata `field`**：修改为 `topic_class.{首个变化的字段}`（`topic_class.access` 或 `topic_class.description`），删除为 `topic_classes`（`errors.proto` 只约定了键名）。
- **`TOPIC_CLASS_INVALID` 的消息**：metadata 只有 `rule`（与 proto 一致），中文消息附上 `protocol/topic` 的说明（如「只有订阅类可以使用通配符 +」）。
- **配额 50 不进配置**：设备协议 §3.3 的协议常量，定义为 `biz.MaxTopicClassesPerProduct`。
- **fuzz**：Topic 类规则的 fuzz 已由 P-C1 的 `protocol/topic.FuzzValidateUserClass` 覆盖；本任务新增的外部输入解析是 Topic 类资源名，新增 `FuzzTopicClassParseName`。
- **超出 §19 T4 文件归属的 apigw 测试修复**：门禁的 `make test-integration` 中 `TestTenantStateRebuildRetry/中途丢失（lost）后退避重试` 偶发失败（重建结果 `ok` 计数期望 1、实际 0）。根因：`TenantStates.rebuild` 先在 `FinishRebuild` 中写入 `_synced`，之后才记录重建结果指标；测试等到 `isSynced` 后立即读指标，两者存在竞争。同一写法共 4 处（该测试的两个子测试、`TestTenantStateInvalidate`、`TestGuardUnsyncedTriggersRebuild`），都改为先 `waitRebuilds` 等指标再核对次数；只改测试，不改 apigw 实现。修复后 3 个测试 `-race -count=100` 通过。该失败阻塞门禁且与 T4 无关，因此随本提交修复。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/product && go test -race -shuffle=on -count=1 ./...` | 通过；新增代码各函数覆盖率：biz 85.7%～100%（biz 包 94.9%），service 85.7%～100%（service 包 95.3%） |
| `cd services/product && go test -race -count=1 -tags integration ./...` | 通过：data（仓储、用例流程、配额边界并发、删除产品与创建交错）、server（鉴权矩阵含 `TopicClassService` 真实实现、G5 全流程） |
| `go test -run XXX -fuzz FuzzTopicClassParseName -fuzztime 60s ./internal/service/` | 通过，约 412 万次执行无失败 |
| `golangci-lint run --build-tags integration ./...`、`golangci-lint run ./...`、`golangci-lint fmt --diff ./...`（product） | 0 issues；无格式差异 |
| `make gogen`、`make lint-arch`、`make docs-lint` | mock 生成无其他差异；架构检查通过；markdownlint 0 issues、Mermaid 261 个图通过、改动记录命名检查通过 |
| `make test-integration` | 首次运行 apigw `TestTenantStateRebuildRetry` 偶发失败（根因与修复见 2.2）；修复后重跑通过：全部模块 `-tags integration -race`，product 的 conf、biz、data、data/migrations、service、server 均 ok |
| `go test -race -count=100 -run 'TestTenantStateRebuildRetry\|TestTenantStateInvalidate\|TestGuardUnsyncedTriggersRebuild'`（apigw biz） | 通过 |
| `make ci`（lint、docs-lint、`-race` 单测、test-scripts、cover-check、cover-diff、secrets） | 通过：lint 0 issues；Mermaid 261 个图通过；单测全部 ok；`services/product/internal/biz` 覆盖率 94.89%（≥ 70%）；合并集成测试覆盖率后变更行覆盖率 97.94%（380/388，≥ 80%，基线 main）；gitleaks 无泄漏 |

### 2.4 评审情况

- 评审共 4 项发现（major 1 项、minor 3 项），全部处理，无驳回：
  - T4-COR-01（major）：已发布产品只改描述原先被放行，与 §19 T4、D4、§7.1、§9.5、`errors.proto` 不符；改为合并后有任何字段变化即返回 `PRODUCT_PUBLISHED_IMMUTABLE`（先于 path 规则校验），无变化仍幂等返回；biz 单测、data 与 server 集成测试的期望同步调整。
  - T4-SEC-01（minor）：随 T4-COR-01 一并解决，实现与 D4、表 COMMENT 一致，记录中的引用已更正。
  - T4-STD-1（minor）：`TestTopicClassCreateWaitsForProductDelete` 中的 goroutine 同时等待 `t.Context()` 取消，测试提前结束时不会卡住。
  - T4-STD-2（minor）：biz 单测的边界循环、必填与依赖错误、读取用例改为表驱动子测试，每个用例独立准备期望。

### 2.5 遗留问题与后续事项

- `topic_class_service.proto` 中 `TopicClassService` 注释的「修改 access 与删除返回 `PRODUCT_PUBLISHED_IMMUTABLE`」只举了两个例子，实际行为以其前半句「已发布的产品只允许新增 Topic 类」及 D4、`errors.proto` 为准（修改描述同样被拒）；注释措辞可在后续触及该 proto 的改动中改为「修改或删除」（不在 T4 文件归属内）。
- T5：`ResolveProductConfig` 在 REPEATABLE READ 快照中读取产品行与 Topic 类时复用 `TopicClassRepo.ListTopicClasses`（按 path 升序）；`implemented()` 追加 `InternalService`。
- T7：e2e 覆盖经 apigw REST 创建 Topic 类。
- 2.2 所列 apigw 测试修复超出 §19 T4 文件归属，只改测试的等待方式，由 apigw 负责人知悉。
