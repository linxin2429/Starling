# 0092 补齐 IAM、产品和设备鉴权矩阵中的拒绝用例

| 项目 | 内容 |
|---|---|
| 编号 | 0092 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [TEST-48](standards/testing.md)、[服务完成标准 §5](standards/definition-of-done.md) |

## 一、计划

### 1.1 背景与目标

在现有鉴权矩阵中补足具备合法 USER 身份但权限不足、持权用户跨租户引用真实对象的证据。

### 1.2 范围

IAM、product、device 的既有对外 RPC。避开匿名方法、本人自助和平台共享对象不适用的断言。仅在用例复现实现问题时同步修复。

### 1.3 方案要点

基于服务现有集成环境，以不同角色与租户签发测试身份。断言无权拒绝、跨租户资源隐藏、列表过滤，必要时核对状态未被错误请求修改。优先复用已冻结的 proto 和用例表。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、product、device |
| API / proto | 无 |
| 数据库 / 迁移 | 仅使用隔离测试数据 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

每项回归定位到具体 RPC。若有误判，仅回退测试调整，不变更已发布权限码或客户数据。

### 1.6 验证方式

执行三个服务鉴权及跨租户集成测试、go test -race、make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0092-p1-rpc-permission-coverage.md` | 本记录 |
| 修改 | `services/iam/server/register_{audit_query,role,department,menu,policy}_integration_test.go` | 覆盖同租户用户在角色、部门、菜单、安全策略和真实登录日志上的缺权拒绝，验证其他租户无法读取日志或引用部门 |
| 修改 | `services/iam/server/register_{app,user}_integration_test.go` | 核对其他租户的列表和总数，拒绝在创建时引用其他租户的负责人、角色和部门，检查批量创建不留部分结果 |
| 修改 | `services/product/server/{server,register_product}_integration_test.go` | 增加只读品类的角色，验证产品读取权限、平台品类写入边界、跨租户产品明细与状态变更 |
| 修改 | `services/device/server/{server,register_device,register_task}_integration_test.go` | 核对只读分组用户访问设备、批量创建设备引用他租户产品、导入任务复用跨租户上传记录或产品的拒绝结果 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按计划复用服务内集成环境和签名主体，未调整业务逻辑和权限码。补齐以下 13 个 RPC 的同租户 USER 缺权用例，均要求 `PERMISSION_DENIED`。

| 测试入口 | 补充的 RPC |
|---|---|
| `TestAuditQueryWiring` | `GetLoginLog` |
| `TestRegisterRoleService` | `GetRole`、`ListRoles` |
| `TestDepartmentServiceIntegration` | `ListDepartments`、`CreateDepartment`、`UpdateDepartment`、`MoveDepartment` |
| `TestRegisterMenuService`、`TestSecurityPolicyService` | `GetMenu`、`GetSecurityPolicy` |
| `TestProductPermissionMatrix` | `GetProduct`、`ListProducts` |
| `TestDeviceDataScopeMatrix` | `GetDevice`、`ListDevices` |

跨租户详情使用真实登录记录和产品资源名。产品测试先发布物模型。属主用相同请求能发布产品、撤销发布。另一租户的产品管理员调用 `GetProduct`、`UpdateProduct`、`DeleteProduct`、`CopyProduct`、`PublishProduct`、`UnpublishProduct`、`RevealProductSecret` 和 `ResetProductSecret` 时，均须返回 `NOT_FOUND` 和 `PRODUCT_NOT_FOUND`，响应为空，产品版本、发布状态、密钥密文摘要、产品行数与 outbox 行数均保持不变。

### 2.3 验证结果

分别在三个服务模块执行 `go test -race -shuffle=on -count=1 -tags integration ./server`。testcontainers 按服务启动临时 PostgreSQL、NATS、Valkey 或 SeaweedFS。产品和设备用例使用各自服务现有的 IAM 替身解析角色权限。

| 工作目录 | 结果 |
|---|---|
| `services/iam` | 通过，302.144 秒 |
| `services/product` | 通过，56.221 秒 |
| `services/device` | 通过，390.465 秒 |

`make ci BASE=fcb976a` 通过，含静态检查、文档校验（307 个 Mermaid 图）、竞态检测、脚本自测、模块覆盖率与密钥扫描。仅改动测试和文档，变更行覆盖率没有可统计的业务语句。

合入主干时按模块分三组运行 `make test-integration`，11 个模块全部通过，`make ci` 再次通过。补测覆盖 13 个对外 RPC 及跨租户边界，未调整业务逻辑。

### 2.4 遗留问题与后续事项

本轮仅覆盖对外 RPC 中适用的权限及租户边界。匿名和本人自助方法沿用原有认证、会话和属主检查，平台共享对象按自身契约验证。
