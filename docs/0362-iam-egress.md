# 0362 IAM 出站单元与审计存储隔离

| 项目 | 内容 |
|---|---|
| 编号 | 0362 |
| 日期 | 2027-01-01 |
| 阶段 | P4 批次 2，IA-05 与 OP-1 的 IAM 部分 |
| 状态 | 已完成 |
| 关联 | [IAM](design/p4-iam.md)、[部署](design/p4-operations.md)、ADR-0063、ADR-0065 |

## 一、计划

### 1.1 背景与目标

企业登录需要独立的出站进程。仅 IAM 主单元有权调用它，外部流量不能携带主单元的存储和令牌签发能力。隔离审计归档与封口桶。

### 1.2 范围

同一 IAM 镜像提供独立配置、gRPC 与管理端口。配置 Compose、Chart、NATS、对象存储及调用身份。四个身份源方法的业务实现按 IA-06 交付。

### 1.3 方案要点

按单元选取配置类型，启动时拒绝多余凭据，网络按调用方向开放。脚本只在新桶创建时启用对象锁，核对既有桶配置。沿用身份和封口模型，不修改登录与归档状态机。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、iam-egress |
| API / proto | 已登记的内部服务，无契约改动 |
| 配置与部署 | IAM 专用调用密钥、对象存储身份、独立网络、审计桶与任务授权 |

### 1.5 风险与回滚

不打开企业登录。先部署对象身份、调用密钥和网络策略。回退时先撤下出站工作负载，再回退 IAM 镜像，保留锁定桶，不能缩短已有对象保留期。

### 1.6 验证方式

检查身份与封口模型。注入主单元凭据确认启动失败，核对实际监听、授权、渲染的部署与网络策略，验证对象读写与禁止修改保留期。最后一轮统一验证全仓与全栈。

## 二、实际改动

### 2.1 变更文件

- `services/iam`、`pkg/conf` 与 `configs/iam-egress.yaml` 增加独立进程选择和严格字段检查。出站进程仅监听 gRPC 和管理端口，使用专用受众与限定 IAM 服务主体的公钥。主单元检查调用密钥与当前及轮换中的 JWT 材料不重用。
- `deploy/helm/starling`、`deploy/compose`、`Makefile`、`deploy/observability/prometheus` 与 `test/helm` 配置双单元、调用方和凭据、网络、端口及采集。Compose 通过 local-ingress 在本机回环地址透传隔离网络中的服务。三个维护工具只继承公共配置。
- `deploy/nats`、`deploy/seaweedfs` 与 `pkg/oss` 集成测试覆盖 IAM 任务、租约与审计存储。初始化脚本单独生成 P4 的 IAM 存储和 OTA 消息凭据，分别投影给对应的中间件。同步开发环境、Chart 说明和账号规范。

### 2.2 与计划的偏差

按 IAM 设计第 15 节由 IA-17 负责 pki 失败审计授权。processor、ota、scheduler 预置公钥，不提前赋予内部权限。IAM 出站单元的公钥和开发指纹沿用 Chart 的 ExternalSecret 分发，无签发私钥或存储口令。按 ADR-0027 的轮换要求允许同一调用方的新旧公钥同时生效。

### 2.3 验证结果

- `make tla SPEC=purge` 检查既有身份与封口模型，正常配置及反例符合预期。未变更模型。
- 以竞态检测运行 IAM 的 conf、server 和 pkg/conf 单测。初审后补测 CLI 保留变量、旧 JWT 公钥复用和双公钥轮换，修复前分别因未知字段、漏拒绝与拒绝轮换失败，修复后全部通过。实际 gRPC 调用中错误受众和服务名均被拒绝，正确调用到达尚未开放业务的协议方法。
- `make check-scripts/p4-env-test.sh`、`make lint-focus BASE=ccc2dcc2`、应用 Chart 的严格 lint 通过。Helm 与 Compose 定向用例覆盖两个环境、凭据轮换、身份源网段与端口、主单元的网络限制、维护任务、隔离网络和渲染配置。初次工具作业继承额外环境变量，生产用例误用固定 kid，调整配置与测试密钥后按用例复测通过。
- 真实 SeaweedFS 的 `TestPurgeAccess` 和 `TestArchiveIsolation` 经竞态检测通过。独立临时容器中两次执行初始化脚本，确认版本和 1 天 COMPLIANCE 配置，执行 `check_s3` 的容器内脚本通过。IAM 修改保留期与删除受保护版本均被拒，iot-app 读写、删除、列举归档均被拒。隔离 NATS 使用实际模板验证三条用户导入与日志导出消费者的 INFO 请求能到达服务器，尚未创建的消费者返回 404。
- 合入批次分支时，清理口令只投影给常驻 iam，三个维护作业与出站单元都不挂载，由 `TestComposeMigrationAccess` 核对。合入后 `make lint-helm`、`make check-scripts/p4-env-test.sh`、受影响包单测、`TestPurgeAccess` 与 `TestArchiveIsolation` 复跑通过。
- 独立复核确认初审的两项修复有效，并用真实 iam 二进制和同版本 nginx 核对了出站进程拒绝多余凭据、19037 与 19137 透传。复核发现 Chart 的出站私钥属性名不含 kid，切换 `keyIDs.iam` 时 ExternalSecret 不变，iam 可能以新 kid 搭配旧私钥启动且照常就绪。属性名改为携带 kid，卷内路径和配置项不变，未同步时新 Pod 无法挂载。`TestIdentityEgressRotation` 修复前因属性名没有变化而失败，修复后 `test/helm` 全部通过。

### 2.4 遗留问题与后续事项

按批次收尾时统一执行全仓、全栈和完整模板验证。本次网络策略证据来自渲染和配置检查，实际 CNI 拒绝效果需在部署集群验收。身份源方法、归档封口与任务处理按 IAM 后续批次实施，当前不开放企业登录。
