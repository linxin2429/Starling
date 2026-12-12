# 0069 apigw 接入 device 后端，同时登记 iam 目录（device T7）

| 项目 | 内容 |
|---|---|
| 编号 | 0069 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) D19、§9.1、§9.2、§9.4、§9.5、§19（T7）；[apigw 设计](design/apigw.md) D10、§8.2 第 7 条、§17；[iam 设计](design/iam.md) §9.2、§9.5、§11；[0057](0057-device-design-and-contracts.md)（契约）；[0054](0054-apigw-product-backend-iam-catalog.md)（product T6，同类改动的先例） |

## 一、计划

### 1.1 背景与目标

device 设计第 19 节拆分的 T7：让 apigw 把 device 的四个对外服务暴露到北向 REST 与 OpenAPI 聚合文档，并在 iam 目录中登记 device 的菜单与角色模板（第 9.4、9.5 节，`catalog_version` 3）。

验收（§19 T7）：apigw 的路由与 OpenAPI 聚合包含 device；apigw、iam 的单测与 `make test-integration` 通过；iam 目录对账测试扫描 `iot.device.v1` 并通过，`TestTemplateCoverage` 通过。

### 1.2 范围

- 做：
  - apigw 后端登记表追加 `device`（受众 `iot-internal`）：`DeviceService`、`DeviceGroupService`、`DeviceImportTaskService`、`DeviceExportTaskService`；`InternalService` 没有 `google.api.http`，不登记。
  - `conf.DefaultConfig` 与 `configs/apigw.yaml` 增加 `backends.device`（`dns:///device:9000`），conf 测试同步。
  - `backends_test.go`：每个后端的路由数加 device 29 条、受众映射加 device、缺少 device 配置时装配失败；`TestRouteTableConsistency` 的不可回放集合加入第 9.2 节「回放：否」的 8 个方法（D19），「已认证非 GET 路由都审计」的断言不加例外；内部方法不注册的断言加入 device 的 4 个。
  - `register_docs_test.go`：tags 断言加入 device 的四个服务，并核对 device 方法的 security（查看密钥只有 Bearer）；`register_docs_integration_test.go`：聚合文档按后端的操作数加 device 29 个。
  - `server_integration_test.go`：`testConfig` 增加 device 后端；假 device（api 模块生成的 `DeviceService` 服务桩）注册在同一个 bufconn 上；新增经完整处理链到达 device 的用例（受众 `iot-internal`、不到达 iam），并以 `CreateDevice` 确认不可回放的方法同键重试返回 409 `completed_not_replayable`、后端只执行一次。
  - apigw 设计 D10、§8.2 第 7 条与 §17 的不可回放集合改为当前全集（iam 2 个、product 2 个、device 8 个）。
  - iam：`menus.yaml` 追加 `device` 目录（设备、分组、导入任务、导出任务）；`role_templates.yaml` 的 `catalog_version` 2 → 3，`tenant_admin` 逐资源追加 `device:{device,deviceGroup,deviceImportTask,deviceExportTask}:*`，`tenant_viewer` 逐资源追加四个 `:read`；`catalog_test.go` 登记版本 3 的摘要、空导入 `iot/device/v1` 并让对账扫描 `iot.device.v1`，新增 device 的扫描与目录用例。
  - iam biz 的两组夹具（`userAdminPerms`、`deptAdminPerms`）按「覆盖内置模板」核对，并新增用例固定「没有 device 权限的自定义管理角色不能再授予内置模板」的升级行为。
  - 文档：iam 设计 §9.2、§9.5、§11 同步。
- 不做：compose 中的 device 服务与 apigw `depends_on`（T8）；device 服务本身的代码（T1～T6，apigw 测试中的 device 后端用 api 模块生成的服务桩）；api 模块（0057 已冻结）；iam `internal.callers.device`（保持 `[iam:rolePermission:resolve, iam:department:expand]`，第 9.5 节第 5 条）。

### 1.3 方案要点

```mermaid
flowchart LR
  C["北向客户端"] --> GW["apigw（路由表 = iam 65 + product 29 + device 29）"]
  GW -->|"aud = iot-internal-iam"| IAM["iam :9000"]
  GW -->|"aud = iot-internal"| P["product :9000"]
  GW -->|"aud = iot-internal"| D["device :9000（T8 部署前不可达，返回 UNAVAILABLE）"]
  D -->|"ResolveRolePermissions、ExpandDepartments"| IAM
```

- **后端登记**：`backends()` 追加 `{Name: "device", Audience: audienceInternal}`；infra 已为 `iot-internal` 建好签发器与服务令牌源，装配不变。`checkBackendConfig` 要求 `backends` 键集合与登记表一致，因此默认配置与 `configs/apigw.yaml` 同步增加 `device`。
- **不可回放**：由 `service.Replayable` 按响应消息是否可能输出 `SENSITIVITY_SECRET` 字段自动判定，测试断言集合恰为 iam 2 个 + product 2 个 + device 8 个（`CreateDevice`、`BatchCreateDevices`、`ResetDeviceSecret`、`RevealDeviceSecret`、`BatchRevealDeviceSecrets`、`GenerateDeviceImportUploadUrl`、`GenerateDeviceImportTaskDownloadUrl`、`GenerateDeviceExportTaskDownloadUrl`）。
- **iam 目录**：`device` 目录下四个页面，操作与权限码一一对应（批量创建与新建同为 `create`，批量查看密钥与查看密钥同为 `revealSecret`，下载结果文件随页面的 `read` 权限，不设单独的操作节点）；内部权限码不上菜单。模板不写 `device:*:*`（会匹配内部权限码，且与 product 写法一致）与 `device:*:read`（`Pattern.Covers` 要求通配段对通配段）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw：新增 device 后端连接与 29 条北向路由。iam：目录版本 3（leader 按版本自动重写各租户内置角色并发出 `permission.changed`） |
| 现有租户的授权行为 | 同步到版本 3 后，`tenant_admin`、`tenant_viewer` 含 device 权限。租户自定义的管理角色若没有对应的 device 权限，就不再覆盖这两个模板：分配 `tenant_viewer` / `tenant_admin` 返回 `PERMISSION_NOT_GRANTABLE`（`check=permission`，如 `permission=device:device:read`）；对持有它们的用户编辑、删除、禁用 / 启用、重置口令、分配角色返回 `PERMISSION_NOT_GRANTABLE`（`check=target`）；解锁、强制下线、吊销会话不受影响。处理：租户管理员给自定义管理角色补上 device 的逐资源权限。这是可授予性防越权的预期行为，发布说明需提示租户管理员 |
| API / proto | 无（使用 0057 冻结的 proto） |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无新增；目录同步沿用 `permission.changed` |
| 配置 / 部署 | `configs/apigw.yaml` 与 apigw 默认配置新增 `backends.device`；T8 之前本地全栈没有 device，经 apigw 调用 device 路由返回 `UNAVAILABLE`（apigw 就绪不依赖后端连接） |

### 1.5 风险与回滚

- 没有 device 权限的自定义管理角色升级后不能再分配或完整管理只读用户与系统管理员（见 1.4）：对租户可见，属于失败时拒绝，不扩大任何权限；`grant_test.go` 的用例固定该行为。当前处于 P1 实现阶段，尚无已部署租户。
- iam 目录版本 3 触发全部租户内置角色重写：属于目录同步的既有机制（iam §5.3），由目录单测守护内容。
- 回滚：还原本次提交；iam 目录版本回退不会让已重写的租户角色回退（同步只在版本更小时重写），需要回滚时以新版本号发布旧内容。

### 1.6 验证方式

- `services/apigw`、`services/iam`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；`golangci-lint run`（两种 build tag）；`GOWORK=off go mod tidy -diff`。
- `test/integration/apigw`：apigw 默认配置新增后端后，场景测试仍以 iam 为后端运行。
- `make docs-lint`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0069-device-apigw-iam-catalog.md` | 本记录 |
| 修改 | `services/apigw/server/backends.go` | 登记表追加 `device` 后端（受众 `iot-internal`）：`DeviceService`、`DeviceGroupService`、`DeviceImportTaskService`、`DeviceExportTaskService` |
| 修改 | `services/apigw/conf/conf.go` | `DefaultConfig().Backends` 增加 `device`（`dns:///device:9000`，`max_attempts = 1`） |
| 修改 | `services/apigw/conf/conf_test.go` | 默认配置与 `configs/apigw.yaml` 的 `backends` 含 `device`、键集合与登记表一致；`TestLoadConfig` 中「未登记的后端」由 `device` 改为 `pki` |
| 修改 | `configs/apigw.yaml` | `backends.device.target: dns:///device:9000` |
| 修改 | `services/apigw/server/backends_test.go` | 路由数 iam 65、product 29、device 29；受众映射含 device；缺少 product 或 device 配置时装配失败；不可回放集合加入 device 的 8 个方法；内部方法不注册的断言加入 device 的 4 个 |
| 修改 | `services/apigw/server/register_docs_test.go` | tags 加入 device 的四个服务；device 方法的 security 断言（查看密钥、批量查看密钥只有 Bearer，其余含 AK/SK）；`operationID` 增加 device 用例 |
| 修改 | `services/apigw/server/register_docs_integration_test.go` | 聚合文档按后端的操作数加 device 29 个 |
| 修改 | `services/apigw/server/server_integration_test.go` | 假 device（api 模块生成的 `DeviceService` 服务桩：`GetDevice`、返回明文密钥的 `CreateDevice`）注册在同一 bufconn 上；`testConfig` 增加 device 后端；`recorder.countOf`；新增 `TestDeviceBackend`（含遍历 Valkey 的 `iot:apigw:idem:*` 核对明文密钥不写入幂等记录、`not_replayable` 计数为 1）；`TestStartupFailures` 中「与登记表不一致」的后端名由 `device` 改为 `pki` |
| 修改 | `services/iam/internal/data/catalog/menus.yaml` | 追加 `device` 目录：设备（7 个操作）、分组（5 个）、导入任务（2 个）、导出任务（2 个） |
| 修改 | `services/iam/internal/data/catalog/role_templates.yaml` | `catalog_version` 3；`tenant_admin` 追加四个 device 逐资源通配，`tenant_viewer` 追加四个读权限；`tenant_admin` 描述与文件头注释同步 |
| 修改 | `services/iam/internal/data/catalog/catalog_test.go` | `templateDigests` 登记版本 3；空导入 `iot/device/v1`，`catalogPackages` 追加 `iot.device.v1`；新增 `TestProtoPermissionsScanDevice`、`TestDeviceCatalog` |
| 修改 | `services/iam/internal/biz/grant_test.go` | 新增 `noDeviceAdminPerms`、`noDeviceTenantAdminPerms` 与 4 个用例（见 2.2）；`deptAdminPerms` 注释说明 `device:*:*` 覆盖版本 3 的 device 读权限 |
| 修改 | `services/iam/internal/biz/user_helpers_test.go` | `userAdminPerms` 注释说明 `device:*:*` 覆盖版本 3 的 device 通配 |
| 修改 | `docs/design/apigw.md` | D10、§8.2 第 7 条的不可回放集合改为当前全集（12 个）；§17「新增后端时」补上该集合与人工确认要求；§1、G1、§3 非目标表、§8.1、§11 指标序列估算、附录 A G-N-1 改为 iam、product、device 共 123 条路由（见 2.2） |
| 修改 | `docs/ops/runbooks/apigw/iot-apigw-latency-budget-burn.md` | 常见原因、排查流程图与后端 gRPC 延迟查询（`iot[.](iam\|product\|device)[.]v1`）加入 device（见 2.2） |
| 修改 | `docs/design/iam.md` | §9.2 `ExpandDepartments` 引用 device 设计；§9.5 `tenant_admin`、`tenant_viewer` 的 device 权限、菜单目录表的 device 行、对账扫描的包与 `catalog_version` 3；§11 `internal.callers.device` 注明理由 |
| 修改 | `docs/design/device.md` | D19、第 9.5 节第 4 条与第 19 节 T7 行的内容列按实现修正；第 19 节末尾追加 0069 勘误 |

### 2.2 与计划及设计的偏差

- **iam biz 夹具不追加权限**：设计第 9.5 节第 4 条要求两组夹具「同步追加」device 权限。实际上 `userAdminPerms` 与 `deptAdminPerms` 在 T7 之前已含 `device:*:*`（自定义角色用例需要覆盖 `device:*:read`），已经覆盖版本 3 新增的 `device:<资源>:*` 与 `device:<资源>:read`，iam biz 单测在模板改动后不改夹具即通过。因此只更新注释，不追加权限。升级行为用例按要求新增：`noDeviceAdminPerms`（补齐了版本 2 的 product 权限、没有 device 权限的自定义管理角色）分配 `tenant_viewer` 返回 `PERMISSION_NOT_GRANTABLE`（`permission=device:device:read`），`ManageFull` 管理只读用户被拒，`ManageScopeOnly`（解锁）仍可执行；另以 `noDeviceTenantAdminPerms`（目录版本 2 的 `tenant_admin` 全部权限、没有 device 权限）分配 `tenant_admin` 返回 `PERMISSION_NOT_GRANTABLE`（`permission=device:device:*`），只有 device 缺失才会导致这条拒绝。
- **apigw 设计 §17**：device 设计 D19 写的是「D10、§8.2 第 7 条与 §17 中写死的不可回放集合」，但 §17 原先并没有写出集合。本任务在 §17「新增后端时」一条补上当前全集与人工确认要求，D10、§8.2 第 7 条按计划改为当前全集；device 设计 D19 与第 19 节 T7 行的内容列同步修正。
- **超出文件归属：apigw 设计其他段落**：apigw 设计 §1、G1、§3 非目标表、§8.1、§11 指标序列估算、附录 A G-N-1 仍按「只有 iam 一个后端」书写（0054 已留下不一致，T7 登记 device 后路由表为 123 条）。按「设计与实现不一致时修正设计」一并修正：总路由数与各后端条数、「proto 尚不存在」只保留 pki、§11 的 (method, route) 组合约 126 个（`iot_http_requests_total` ≈ 500 条，未超过 G-N-6 次要项的 250 个组合阈值；耗时 histogram 按 G-N-6 方案 (b) 只按 `method` 区分，至多 130 条），G-N-1 的落地列注明 product（0054）、device（0069）已登记。
- **超出文件归属：apigw 延迟预算 runbook**：T7 之后 apigw 转发 device 的 29 条路由，`iot-apigw-latency-budget-burn.md` 的后端拆分查询只匹配 iam、product，查不到 device 的后端延迟；第 19 节没有把它分给任何任务（T8 只有 `docs/ops/runbooks/device/**`）。参照 0054 在接入 product 的同一任务里扩展该 runbook 的做法，正则改为 `iam|product|device`，常见原因与排查流程图的后端补上 device。
- 以上设计文字已修正：device 设计第 9.5 节第 4 条、D19 与第 19 节 T7 行，第 19 节末尾追加勘误（含两处超出文件归属的修改）。确认登记：

  | 项目 | 内容 |
  |---|---|
  | 确认人 | 设计负责人（0057） |
  | 确认时间 | 2026-12-12，随 T7 任务下达与 T7 评审处理 |
  | 依据 | 夹具已覆盖版本 3 模板（单测不改夹具即通过）；§17 原文没有可替换的集合；apigw 设计与 runbook 中按单一后端书写的内容与路由表不一致 |
  | 结论 | 夹具只更新注释；§17 补上集合；设计第 9.5 节第 4 条、D19 与第 19 节 T7 行按实现修正；apigw 设计其他段落与延迟预算 runbook 随 T7 修正；第 19 节补勘误 |

- **超出计划的测试改动（在文件归属内）**：`conf_test.go` 的 `TestLoadConfig` 与 `server_integration_test.go` 的 `TestStartupFailures` 原先用 `device` 充当「未登记的后端」，device 登记后改用 `pki`，断言含义不变。
- **`register_docs.go` 未修改**：它按登记表合并文档，登记 device 后无需改动；文件归属中列出但不需要修改。
- **集成测试中的 device 后端**：按任务约定用 api 模块生成的 `devicev1.UnimplementedDeviceServiceServer` 服务桩（T1 尚未合入），除计划的「经完整处理链到达 device」外，另以 `CreateDevice` 确认 D19 的不可回放行为（同键重试 409 `completed_not_replayable`，后端只执行一次，明文密钥不出现在 409 响应与 Valkey 幂等记录中）。

评审处理（7 条，均为 minor，全部成立并已修复；第 4、7 条内容相同，合并处理）：

| # | 发现 | 结论 | 处理 |
|---|---|---|---|
| 1 | device 设计第 19 节 T7 行内容列仍写「D10、§8.2 第 7 条与 §17 的不可回放集合改为当前全集」，暗示 §17 原有集合，与修正后的 D19、勘误矛盾 | 成立 | 内容列改为与 D19 一致：「D10、§8.2 第 7 条中的不可回放集合改为当前全集……§17『新增后端时』一条补上该集合与人工确认要求」；勘误补「上表 T7 行的内容列同步修正」。文件归属列「D10、§8.2 第 7 条与 §17」列的是 T7 可修改的段落，§17 确实被修改，保持不变 |
| 2 | apigw 延迟预算 runbook 的后端只写 iam、product，拆分查询正则查不到 device，且没有任务负责 | 成立 | 按偏差在 T7 修改：正则改为 `iam\|product\|device`，常见原因与排查流程图补上 device；2.2 记偏差、设计第 19 节勘误登记 |
| 3 | apigw 设计 §1、§3、G1、§8.1、§11 容量估算、G-N-1 仍按单一 iam 后端书写 | 成立 | 按偏差在 T7 修正（见上文「超出文件归属：apigw 设计其他段落」）；2.4 删除原遗留项 |
| 4、7 | 状态标为「已完成」，但 `make ci`、全仓 `make test-integration`、`make cover-diff` 未执行 | 成立 | 已执行这三项门禁，命令与结果见 2.3 |
| 5 | 「未补 device 权限的自定义管理角色不能分配系统管理员」用例的调用方缺少 tenant_admin 的多项非 device 权限，且只断言 `check`，不能证明 device 升级行为 | 成立 | 新增 `noDeviceTenantAdminPerms`（目录版本 2 的 tenant_admin 全部权限、没有 device 权限），该用例改用它并断言 `permission=device:device:*`；2.2 的表述同步 |
| 6 | `deviceSecretValue` 注释称核对不写入幂等记录，`TestDeviceBackend` 实际只检查 409 响应体 | 成立 | `TestDeviceBackend` 建临时 redis 客户端遍历 `iot:apigw:idem:*`（断言非空），用 `HGetAll` 断言各字段不含明文密钥，并断言 `iot_apigw_idempotency_requests_total{result="not_replayable"} 1`；测试文档注释同步 |

### 2.3 验证结果

下表为基于 main `789dd77` 的结果。提交后又移到 main 的 `17b7fa5`（0063 device T1 合入）之上：设计第 19 节的 T7、T8 两行与 T1 的修改冲突（T7 行取本任务的修改，T8 行取 T1 的修改），末尾勘误段两段都保留；随后在 `17b7fa5` 上重跑 `make ci`，结果见表末一行。

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/apigw && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `cd services/apigw && go test -race -count=1 ./...` | 通过 |
| `cd services/apigw && go test -race -count=1 -tags integration ./...` | 通过（`server` 14.0s；`TestDeviceBackend`、`TestDocsEndpoints`、`TestStartupFailures` 以 `-v` 确认执行并通过） |
| `cd test && go test -race -count=1 -tags integration ./integration/apigw/...` | 通过（apigw 默认配置新增 device 后端后，场景测试仍以 iam 为后端运行） |
| `cd services/iam && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `cd services/iam && go test -race -count=1 ./...` | 通过 |
| `cd services/iam && go test -race -count=1 -tags integration ./...` | 通过（`server` 287s、`internal/data` 36.1s） |
| `golangci-lint run ./...` 与 `golangci-lint run --build-tags integration ./...`（apigw、iam） | 0 issues |
| `GOWORK=off go mod tidy -diff`（apigw、iam） | 无差异 |
| `make docs-lint` | 通过（markdownlint 0 issues、Mermaid 292 个图、改动记录与 ADR 命名检查） |
| 评审修复后：`cd services/iam && go test -race -count=1 ./internal/biz/ ./internal/data/catalog/` | 通过 |
| 评审修复后：`cd services/apigw && go test -race -count=1 -tags integration -run TestDeviceBackend -v ./server/` | 通过 |
| 评审修复后：`golangci-lint run ./...` 与 `golangci-lint run --build-tags integration ./...`（apigw、iam） | 0 issues |
| `make test-integration`（全仓，评审修复后） | 通过：81 个包 ok、无 FAIL（`services/apigw/server` 14.4s、`services/iam/server` 277s、`test/integration/apigw` 12.9s） |
| `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets，评审修复后） | 通过：golangci-lint 各模块 0 issues、错误码一致、模块架构与 actionlint 通过；markdownlint 0 issues、Mermaid 292 个图；单测全部通过；覆盖率门禁 pkg 96.47%、protocol 98.89%、apigw biz 98.99%、iam biz 98.26%、product biz 95.40%；`cover-diff` 合并上面的集成测试覆盖率，变更行覆盖率 100%（19/19：`conf.go` 3/3、`backends.go` 16/16，基线 main）；gitleaks 无泄漏 |
| 提交前复跑（基于最新 main `789dd77`，与开工基线相同，无需变基）：`make test-integration` 后 `make ci` | 通过：集成测试 81 个包 ok、无 FAIL（`services/apigw/server` 14.4s、`services/iam/server` 276s、`test/integration/apigw` 13.1s）；`make ci` 退出码 0，各项结果与上一行一致（覆盖率门禁数值相同，变更行覆盖率 100%，19/19） |
| 移到 main `17b7fa5`（T1 合入）后：`make ci` | 通过：退出码 0，golangci-lint 各模块 0 issues（含新增的 `services/device`），markdownlint 0 issues，变更行覆盖率 100%（19/19） |

### 2.4 遗留问题与后续事项

- T8：compose 中的 device 服务与 apigw `depends_on`；在此之前本地全栈经 apigw 调用 device 路由返回 `UNAVAILABLE`（apigw 就绪不依赖后端连接）。
- 发布说明：版本 3 目录上线时提示租户管理员给自定义管理角色补 device 的逐资源权限（见 1.4）。
