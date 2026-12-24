# 0113 protocol/topic 分类、过滤匹配与 ACL（T2-12）

| 项目 | 内容 |
|---|---|
| 编号 | 0113 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [设备协议](protocol/device-protocol-v1.md) 第 3 章、§10.1、§10.2，[P2 数据面共享契约](design/data-plane.md) §7.1、§16.12，[product 设计](design/product.md) 附录 A P-N-4 |

## 一、计划

### 1.1 背景与目标

connector 按 Topic 判定权限，processor 按 Topic 识别报文，command 校验自定义下行的 Topic，SDK 构造 Topic。四处须使用同一份规则，否则会出现「接入层放行而处理层不认识」或越权订阅。

### 1.2 范围

- 做：
  - 协议 §3.2 全部 Topic 的分类、method 推导、应答 Topic 与构造；
  - 过滤器匹配与校验、共享订阅识别；
  - 直连设备、网关与网关代理子设备的发布与订阅权限。
- 不做：订阅数量上限、拒绝计数与原因码（connector）；产品配置未命中时的回源（`pkg/productclient`）；网关子设备登录状态与拓扑的实现（P4，本次只定义接口）。

### 1.3 方案要点

- **一张表**：§3.2 中路径固定的行写成一张表，分类、构造与 method 都由它得出；事件与服务的路径含标识符，单独处理。
- **方向**：应答与请求属于同一功能，以 `Reply` 区分，方向相反。
- **订阅判定**：
  - 不含通配符时按分类结果判定，只放行下行与应答；
  - 含通配符时，前缀、`productKey` 与 `deviceName` 必须是字面值，通配符只能出现在协议允许整体订阅的范围内（`/sys/{pk}/{dn}/`、`/broadcast/{pk}/`、网关的 `/ext/session/{pk}/{dn}/`）；
  - 自定义 Topic 按「过滤器匹配的全部 Topic 都在某个订阅类之内」判定，不考虑多个类的并集，结果只会偏严。
- **子设备**：网关代理的依据由接口 `SubDevices` 提供；P2 传入 nil，子设备 Topic 一律拒绝。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，新增能力；后续由 connector、processor、command、SDK 使用 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

没有调用方，回滚为删除新增文件。越权是主要风险，以 fuzz 断言「放行的订阅不能匹配任何他人的 Topic」。

### 1.6 验证方式

协议 §3.2 逐行用例（分类、构造、应答往返）；§3.4 的允许与越界用例；三个 fuzz；`make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `protocol/topic/classify.go`、`filter.go`、`acl.go` | 分类与构造、过滤匹配、权限判定 |
| 新增 | `protocol/topic/classify_test.go`、`filter_test.go`、`acl_test.go`、`fuzz_acl_test.go` | 单元测试与 fuzz |
| 修改 | `protocol/topic/topic.go` | 包注释 |

### 2.2 与计划的偏差

- 契约 §16.12 的 `CanPublish(topic)` 除是否放行外还返回分类结果，connector 识别 `combine/*` 时不必再分类一次。
- 服务标识符允许以 `_reply` 结尾，此时它的请求 Topic 与另一服务的应答 Topic 同形。`Classify` 按应答识别；订阅判定对两者都放行，因为上行不在 broker 内路由，订阅到上行 Topic 不会收到报文。

### 2.3 验证结果

- `go test -race -cover ./topic`：通过，语句覆盖率 99.6%。
- `FuzzClassify`、`FuzzMatchFilter`、`FuzzACL` 各运行 20 秒，各约 200 万次执行，没有失败输入。
- `make ci` 的全部检查项：通过。

### 2.4 遗留问题与后续事项

- 物模型同时定义服务 `x` 与 `x_reply` 时，`x_reply` 的下行请求与 `x` 的应答使用同一个 Topic，订阅了 `/sys/{pk}/{dn}/#` 的设备能收到请求，但 SDK 与平台都会把它识别为应答。product 在 P2 修订时应禁止服务标识符以 `_reply` 结尾。
