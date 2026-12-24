# 0136 引入 MQTT 引擎源码与独立检查

| 项目 | 内容 |
|---|---|
| 编号 | 0136 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 基线、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

[ADR-0020](adr/0020-mochi-jetstream-puback-verification.md) 已要求为 MQTT 协议引擎维护可审查的本地补丁。建立基线，保证所有使用方在工作区、独立构建和容器构建时引用同一份源码。

### 1.2 范围

引入库源码、上游测试、模块定义和 MIT 许可证。上游的命令、示例、发布配置和镜像不随仓库分发。测试中的私钥改为运行时生成。协议行为的补丁与各自回归测试另行提交。

### 1.3 方案要点

校验模块缓存的来源、提交号和校验和，保留上游 go.mod 与 go.sum。archcheck 核对本地替换路径和 fork 的工作区边界。新增独立的竞态测试目标，纳入本地与托管 CI。

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
|---|---|---|---|---|---|---|
| `github.com/mochi-mqtt/server/v2` | v2.7.9（5b7f94bd） | 嵌入式 MQTT 引擎 | MIT | 依 ADR-0020 由平台维护补丁 | 直接使用上游 v2.7.9 无法解决双向在途记录冲突 | `test` 已有依赖改为本地替换，后续 connector 复用 |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | third_party/mochi-mqtt、archcheck、构建与测试 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 无迁移，构建时按 replace 路径带上 fork |

### 1.5 风险与回滚

测试需避免固定端口或私钥污染开发环境。若构建回归，连同 replace、archcheck、构建门禁一起回滚。后续组件使用新增接口后需先回滚使用方。

### 1.6 验证方式

核对源码版本、许可证、替换路径与原始测试。提交前运行 `make ci`。

## 二、实际改动

从校验和匹配的模块缓存引入 mochi-mqtt v2.7.9 的库和库测试。上游提交为 `5b7f94bde4072edf6db62b69345f9454cae4936f`，模块路径、Go 1.21 语言版本与依赖锁定文件保留原样。测试工具链按工作区选择，fork 在 `GOWORK=off` 下独立运行。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0136-mochi-baseline.md` | 本记录 |
| 新增 | `third_party/mochi-mqtt/` | v2.7.9 库源码、测试、模块文件、MIT 许可证、基线与维护记录 |
| 修改 | `tools/cmd/archcheck/{main,main_test}.go` | 强制使用方在各自的 go.mod 相对替换，拒绝工作区级覆盖、版本限定替换和第三方模块加入 go.work |
| 修改 | `tools/cmd/diffcover/{diff,main,unit_test}.go` | 按 DEP-50 排除仓库顶层的独立 fork，保留平台代码原门槛 |
| 修改 | `Makefile`、`.github/workflows/ci.yml` | 本地与托管 CI 运行独立的 fork 竞态测试 |
| 修改 | `test/go.mod`、`test/go.sum`、`test/spike/mqtt/session.go` | 原型使用同一 fork，注明其会话对账与 P2 的差异 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

上游测试还使用固定端口，且模拟 Redis 在默认端口启动失败时仍可能访问宿主机已有实例。基线将 TCP、HTTP、WebSocket 测试改为回环动态端口，Redis 存储测试使用独立 miniredis 和本测试的客户端。证书仅在监听器测试运行期间在内存中生成。未调整协议引擎的生产行为。

### 2.3 验证结果

- `go mod download -json github.com/mochi-mqtt/server/v2@v2.7.9` 核对版本、来源和原 test/go.sum 已记录的校验和。独立整理 test 模块并执行 `go work sync` 后，本地替换生效。
- `make test-third-party` 运行全部库测试通过。监听器回归重复 10 次通过。`gitleaks dir third_party --no-banner --redact` 未发现泄露。
- `make ci` 通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 100.00%（要求 ≥ 80%，变更语句行 23/23，基线 main）。

### 2.4 遗留问题与后续事项

补丁及原型的行为断言分列 0137 至 0146。后续按 ADR-0020 每月比对上游变更。
