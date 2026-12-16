# 0088 交付五个 P1 服务的 Helm 工作负载模板

| 项目 | 内容 |
|---|---|
| 编号 | 0088 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [服务完成标准 §5.5](standards/definition-of-done.md)、[平台设计 §9、§10](architecture/platform-design.md)、[CFG-31](standards/configuration.md) |

## 一、计划

### 1.1 背景与目标

五个 P1 服务已用 Compose 验收。按 AGENTS.md 第 9 节和服务级完成标准补齐对应工作负载模板，提前验证部署参数、迁移边界与凭据隔离。

### 1.2 范围

将 iam、product、device 的迁移入口改为只加载迁移所需的配置，允许作业单独挂载迁移口令，保留 iam 服务维护分区所需连接。在 starling Chart 交付 iam、product、device、pki、apigw 的应用模板与验证脚本，说明集群依赖和安装顺序。仅验证服务层。生产依赖套件、全量 HA、容量基线、备份、恢复、升级与混沌演练按 P5 计划交付。

### 1.3 方案要点

共用模板生成 Deployment、Service、探针、资源、HPA、PDB、NetworkPolicy、ServiceMonitor、ExternalSecret 以及四个数据库迁移钩子。运行、迁移分别引用配置与只读密钥，迁移先于发布。校验非 root 进程可读取限定的材料，禁止在 values 中填入私钥或口令。复用 pki 的独立迁移配置方式，保留部署角色、保留期、前滚与严格密钥限制，同步收窄 Compose 的迁移作业挂载。用正反例检查渲染结果和服务配置一致性，更新已登记的各服务部署边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、apigw、product、device、pki |
| API / proto | 无 |
| 数据库 / 迁移 | 复用已有迁移命令，不新增 SQL |
| 事件契约 | 无 |
| 配置 / 部署 | 新增 deploy/helm/starling，保留本地 Compose 启动方式。 |

### 1.5 风险与回滚

配置、Secret、网络或依赖未就绪可能阻止迁移或上线。先校验清单与依赖，部署失败时停止发布并保留外置配置和已有数据。服务版本按兼容范围回滚，数据库只前滚。

### 1.6 验证方式

验证三个迁移入口在只有运维凭据时可启动，测试错误配置、保留期与真实数据库迁移。执行 helm lint、helm template、清单结构与安全约束检查、反例、配置与部署命令验证、make ci。验证阶段不向外部集群发送资源。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0088-p1-service-helm.md` | 本记录 |
| 新增 | `deploy/helm/starling/{Chart.yaml,values.yaml,values.schema.json,README.md}` | 默认值、类型与命名限制、空库引导、密钥轮换、升级和回滚 |
| 新增 | `deploy/helm/starling/templates/{_helpers.tpl,_pod.tpl,services.yaml,network.yaml,external-secrets.yaml,migrate.yaml}` | 五个常驻服务、四个迁移钩子、单独发布的迁移访问权限 |
| 新增 | `test/helm/{manifests,config,fixtures,compose,rotation}_test.go` | 渲染、真实配置装载、非法输入、轮换、跨清单与 Compose 凭据校验 |
| 修改 | `Makefile`、`.github/workflows/ci.yml`、`test/go.mod` | `make lint-helm` 与 CI 串行检查，测试模块引用本地 pki 包 |
| 修改 | `pkg/conf/{conf,conf_test}.go` | 在读取环境变量对应的密钥文件前过滤无关配置段 |
| 修改 | `services/{iam,product,device,pki}/conf/{conf,conf_test}.go` | 只解析作业必需的配置，保留生产和预发布的开发材料限制 |
| 修改 | `services/{iam,product,device}/server/{migrate,server_integration_test}.go` | 迁移入口与真实数据库幂等、保留期和只前滚测试 |
| 修改 | `deploy/compose/docker-compose.yaml`、`configs/{iam,product,device}.yaml` | 收窄迁移与一次性作业的密钥挂载 |
| 修改 | `docs/design/{iam,apigw,product,device,pki}.md`、`docs/ops/local-environment.md` | 更新模板交付边界、启动顺序与凭据说明 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

首次安装的迁移钩子早于应用资源。为防止空库等待尚未创建的 Secret，迁移访问层独立发布，空库的 IAM 引导、PKI 密封包导入按[部署手册](../deploy/helm/starling/README.md)单独授权。复核时补充了 IAM 的 JWT 与刷新令牌新旧密钥共存，并移除三个一次性 IAM 作业从常驻应用继承的迁移口令。常驻 IAM 的分区维护仍需要独立的迁移连接。扫描器把两处 Helm 命令行测试中的示例存储前缀判为凭据，复核后改用短测试路径。测试逐项校验预发布与生产环境中每个远端键的路径、服务和角色。未调整扫描规则。

CI 下载固定 SHA-256 的 [Helm 4.3.3](https://github.com/helm/helm/blob/v4.3.3/LICENSE)（Apache-2.0），用于与部署端一致的渲染与配置验证。未新增第三方 Go 依赖。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make tidy`、`git diff --cached --check` | 在暂存内容副本中逐模块整理并执行 `go work sync`，全部模块和工作区依赖文件散列不变。差异格式检查通过 |
| `make lint-helm` | 两种模式的严格校验、Go lint 和竞态测试通过。预发布与生产共用服务实际加载器，覆盖 5 个服务和 4 个迁移作业。新旧 JWT 在重叠窗口验签成功，刷新密钥映射和当前 kid 正确，非法或重复 kid 均被拒绝 |
| `helm template`、JSON Schema 与 Trivy 0.76.2 | 39 个应用资源与 8 个迁移访问资源通过 Kubernetes 1.34 严格结构或对应 CRD 校验。渲染结果与暂存文件扫描均无 HIGH / CRITICAL 发现 |
| `docker compose config --format json` | 对比全部 37 个服务。只有 iam、product、device 的迁移作业与 iam 的 bootstrap、seed、dek-rewrap 发生变化。四个迁移作业只挂载迁移口令和指纹清单 |
| `go test -race -shuffle=on` 和 `-tags integration` 定向测试 | `pkg/conf` 和四个服务的配置与迁移用例通过。真实 PostgreSQL 上首次执行、重复执行、拒绝生产回退、IAM 分区创建均符合预期 |
| `make test-integration`、`make up`、两轮 `make seed`、`make smoke`、`make verify-obs`、`make e2e` | 集成测试按模块分三组运行，11 个模块全通过。保留数据升级，22 个常驻服务健康，8 个初始化作业退出码为零。21 项冒烟、15 项观测、两包 7 个顶层用例全部通过，无跳过。五个业务服务的 20 个管理端点可用。网关 OpenAPI 登记 128 个公开操作。每个服务抽查三个 exemplar，均在 Tempo 和 Loki 找到对应追踪和日志 |
| `make ci` | 串行执行 `make lint-helm` 和 `make ci` 全部通过。284 份 Markdown、308 个 Mermaid 图、竞态测试、脚本自测通过，变更行 119/119（100%），gitleaks 无发现 |

### 2.4 遗留问题与后续事项

本地验证覆盖模板、配置加载和 Compose 运行。未向 Kubernetes 集群发布。生产 SecretStore、网格、策略执行效果、全量依赖和 HA 演练在 P5 按目标集群验收。
