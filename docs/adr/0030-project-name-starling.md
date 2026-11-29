---
status: 已接受
date: 2026-11-30
decision-makers: 仓库所有者
---

# ADR-0030 项目命名为 Starling，Go 模块路径改为 `github.com/linxin2429/Starling/<目录>`

## 背景与问题

仓库此前没有正式的项目名，代码与部署资产沿用目录名 `iot-platform`，模块路径为 `github.com/dengxinlin/iot-platform/<目录>`（ADR-0002 落地约定第 2 条）。该路径没有对应的远端仓库，模块无法被外部 `go get`。仓库所有者将项目命名为 **Starling**（椋鸟：成千上万只个体各自只响应身边少数同伴，却汇聚成协调一致的鸟群，对应海量设备经事件驱动形成整体行为），并在 GitHub 建立了仓库 `https://github.com/linxin2429/Starling`。

**本 ADR 部分取代 ADR-0002**：只替换落地约定第 2 条中的模块路径。ADR-0002 的其余决策（服务划分、多模块工作区、依赖矩阵、`replace` 约定等）不变，ADR-0002 仍为「已接受」。

问题：项目名与模块路径如何确定，项目名在代码、部署资产与运行时标识中如何体现？

## 决策驱动因素

- 模块路径必须与真实的远端仓库一致，`go get`、镜像 OCI 标签、文档链接才能指向有效地址。
- 改名只涉及标识，不改变任何行为、契约语义与模块边界。
- 领域前缀（`iot`）描述业务领域而非产品名，涉及 proto 包名、权限码、NATS subject、TDengine 库名、环境变量等跨服务契约，改动收益为零、风险高。

## 备选方案

- 模块路径与仓库名大小写一致：`github.com/linxin2429/Starling/<目录>`
- 模块路径全小写：`github.com/linxin2429/starling/<目录>`
- 保留 `github.com/dengxinlin/iot-platform/<目录>`，只改展示名

## 决策结果

选择：「模块路径与仓库名大小写一致」。Go 模块路径区分大小写（代理协议把大写字母转义为 `!` 加小写），而 GitHub 仓库地址不区分大小写；与仓库名保持一致，仓库 URL、`go get` 路径与 `go.mod` 声明三者完全相同，不会出现「声明路径与导入路径不一致」的拉取错误。

落地约定：

1. **模块路径**：全部模块（含不加入工作区的 `tools`）为 `github.com/linxin2429/Starling/<目录>`；proto 的 `go_package`、golangci-lint 的 goimports 本地前缀与 depguard 规则、archcheck 依赖矩阵、Makefile 与 Dockerfile 的 `-ldflags -X` 路径随之更新。
2. **产品名**：文档标题与概览使用「Starling」。
3. **运行时与部署标识**：需要小写的位置统一用 `starling`——compose 项目名、镜像仓库前缀（`starling/<名称>`、本地叠加镜像 `starling-local/*`）、Helm Chart 名、发布产物前缀、Grafana 看板 provider、用户令牌与内部主体令牌的默认签发方 `iss`、egress 的 User-Agent。弱口令清单增加 `starling`。
4. **保持不变**：领域前缀 `iot`（proto 包 `iot.<domain>.v1`、权限码、`IOT_` 环境变量、`iotctl`、NATS subject、TDengine 库名、令牌受众 `aud`）；历史改动记录与已接受 ADR 正文中的旧路径按历史保留。

### 影响

**正面**

- 模块可被外部按真实地址拉取；文档、OCI 标签与 issue 模板中的链接有效。
- 产品名在代码与部署资产中统一。

**负面**

- 本地已有的 compose 卷、网络与镜像以 `iot-platform` 为前缀，改名后 `make up` 会新建一套空环境；旧资源需手动清理（`docker compose -p iot-platform down -v`，以及删除 `iot-platform*` 镜像）。
- 默认 `iss` 改变后，改名前签发的令牌校验失败。项目尚未投入生产，只影响本地会话，重新登录即可。

### 确认方式

- `make generate` 后生成代码无差异；`make lint`（含 archcheck、depguard）与 `make ci` 通过。
- 仓库内（历史改动记录与已接受 ADR 正文除外）不再出现 `github.com/dengxinlin/iot-platform`。

## 各方案优缺点

### 模块路径与仓库名大小写一致

- 优点：与 GitHub 仓库名、克隆 URL 完全一致，无歧义。
- 缺点：导入路径含大写字母，不符合多数 Go 项目的小写习惯；属于外观问题，不影响工具链。

### 模块路径全小写

- 优点：符合常见的小写习惯。
- 缺点：与仓库名大小写不一致，使用者按仓库 URL 原样拼写导入路径时会因路径不匹配而拉取失败。

### 保留旧路径

- 优点：零改动。
- 缺点：路径不对应任何远端仓库，模块无法拉取，链接全部失效；否决。

## 相关链接

- 相关 ADR：[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)
- 改动记录：[0036 项目命名为 Starling](../0036-rename-to-starling.md)
