# 容器镜像构建

| 项目 | 内容 |
|---|---|
| 构建文件 | `deploy/docker/Dockerfile`（全部服务与应用共用） |
| 构建脚本 | `scripts/docker-build.sh`（`make docker`、`make docker SVC=<名称>`） |
| 关联 | 设计文档 §9；[安全编码规范](../standards/security.md) SEC-100；[依赖管理规范](../standards/dependency-management.md) DEP-40；改动记录 [0018](../0018-docker-build-and-iotctl.md)、[0019](../0019-p0-acceptance.md)（`MAIN` 参数与 `test/cmd/*` 示例服务）、[0023](../0023-pkg-p1-prereq.md)（内置 `probe` 子命令） |

## 1. 构建流程

```mermaid
flowchart TB
  A["make docker SVC=iotctl"] --> B["scripts/docker-build.sh"]
  B --> C["定位目标：services/&lt;名称&gt;、apps/&lt;名称&gt;（入口 cmd/&lt;名称&gt;）<br/>或 test/cmd/&lt;名称&gt;（向上查找所属模块 test）"]
  C --> D["解析 go.mod 的本地 replace（递归）<br/>apps/iotctl → pkg → api"]
  D --> E["tar 打包：Dockerfile + 闭包内模块中 git ls-files 列出的文件<br/>（已跟踪 + 未被忽略，不含 *_test.go）"]
  E --> F["build 阶段（golang:1.27.5-alpine3.24）<br/>GOWORK=off · CGO_ENABLED=0 · -trimpath<br/>交叉编译 TARGETOS/TARGETARCH"]
  F --> G["运行阶段（distroless static-debian13:nonroot）<br/>/usr/local/bin/app · USER 65532:65532"]
  G --> H["校验：--read-only --cap-drop ALL<br/>运行 version，检查运行用户"]
```

- **模拟器**在 P2 只用 `make build` 构建宿主机二进制，默认镜像列表不包含 `apps/simulator`。
- **构建目标**：服务与应用的入口固定为 `<模块>/cmd/<模块目录名>`；`test` 模块中的示例服务（如 `test/cmd/obsdemo`）由脚本向上找到所属模块，以 `--build-arg MAIN=./cmd/<名称>` 指定入口，镜像名取入口目录名。Dockerfile 的 `MAIN` 参数默认为 `./cmd/<SVC 目录名>`。构建阶段不预先执行 `go mod download`，`go build` 只下载入口实际用到的模块（`test` 模块带有大量测试依赖）。
- **最小上下文**：只把目标模块及其依赖的本地模块传给 Docker；文件清单取自 `git ls-files --cached --others --exclude-standard`，被 `.gitignore` 忽略的本地文件（`.env`、`*.local.yaml`、开发时生成的 `*.key` / `*.pem`、覆盖率文件等）不会进入构建上下文与 BuildKit 缓存，因此脚本必须在 git 工作区中执行。构建在 `GOWORK=off` 下进行，同时验证模块可以脱离工作区独立构建（AGENTS.md §3.1 的 replace 规则）。也可以直接以仓库根目录为上下文构建（`.dockerignore` 排除无关内容），结果相同：

  ```bash
  docker build -f deploy/docker/Dockerfile --build-arg SVC=apps/iotctl --build-arg NAME=iotctl -t starling/iotctl:dev .
  ```

  `.dockerignore` 排除了 `test/`，`test` 模块中的示例服务只能经 `scripts/docker-build.sh` 构建。

- **基础镜像**按 tag + digest 固定，Dependabot（`docker` 生态，`/deploy/**`）每周检查升级：

  | 阶段 | 镜像 |
  |---|---|
  | build | `golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868` |
  | 运行 | `gcr.io/distroless/static-debian13:nonroot@sha256:25ac8f0c3b2334a9eb05452266bd4697864a8c8ef0ef71e5e6480d7f92868329` |

- **缓存**：Go 模块与编译缓存使用 BuildKit cache mount，重复构建只编译变更的包。
- **多架构**：build 阶段以 `$BUILDPLATFORM` 运行并交叉编译，`PLATFORMS=linux/amd64,linux/arm64 PUSH=1 make docker` 用 buildx 构建并推送多架构清单。

## 2. 镜像内容与运行约束

| 项 | 取值 |
|---|---|
| 入口 | `ENTRYPOINT ["/usr/local/bin/app"]`，子命令作为参数传入（服务为 `serve`、`migrate …`，iotctl 为各运维子命令） |
| 用户 | `65532:65532`（distroless nonroot），满足 `runAsNonRoot` |
| 文件系统 | 二进制不写任何文件，支持 `readOnlyRootFilesystem: true`；时区数据库编译进二进制（GO-83） |
| 权限 | 不需要任何 capability：`capabilities.drop: [ALL]`、`allowPrivilegeEscalation: false`、`seccompProfile: RuntimeDefault`（SEC-100） |
| 配置 | 默认读取 `/etc/iot/<名称>.yaml`（ConfigMap 挂载），口令经 `*_FILE` 指向 Secret 挂载的文件（CFG-04：禁止写入镜像） |
| 版本 | ldflags 注入 `pkg/buildinfo`：`<名称> version` 与管理端口 `/buildinfo` 输出 |
| 健康检查 | 镜像内没有 shell / wget / curl，容器 healthcheck 使用二进制内置的 `probe` 子命令（见下文） |

**健康检查（`probe` 子命令）**：凡以 `pkg/app/cli` 为入口的程序都内置 `probe`，以 GET 请求管理端口的就绪端点，2xx 时退出码为 0，非 2xx、重定向、连接失败或超时时退出码为 1。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--url` | `http://127.0.0.1:9090/readyz` | 探测地址；默认值与 `app.DefaultConfig` 的管理端口一致，程序可通过 `cli.Spec.ProbeURL` 修改默认值 |
| `--timeout` | `3s` | 单次探测超时 |

```yaml
# compose（deploy/compose/docker-compose.yaml 中的 obsdemo 即为此写法）
healthcheck:
  test: ["CMD", "/usr/local/bin/app", "probe", "--url", "http://127.0.0.1:9090/readyz"]
```

Kubernetes 直接使用 `httpGet` 探针访问管理端口的 `/healthz`、`/readyz`，不需要 `probe` 子命令。

OCI 标签（`docker image inspect` 可见）：

| 标签 | 值 |
|---|---|
| `org.opencontainers.image.title` | 镜像名，如 `iotctl` |
| `org.opencontainers.image.version` | `VERSION`（默认 `git describe --tags --always --dirty`） |
| `org.opencontainers.image.revision` | 提交短哈希 |
| `org.opencontainers.image.created` | 构建时间（UTC，RFC 3339） |
| `org.opencontainers.image.source` / `url` | 仓库地址 |
| `org.opencontainers.image.base.name` | 运行阶段基础镜像 |

## 3. 构建参数

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `IMAGE_REPO` | `starling` | 镜像名为 `<IMAGE_REPO>/<名称>:<IMAGE_TAG>`，推送时设为仓库地址，如 `ghcr.io/linxin2429/starling` |
| `IMAGE_TAG` | `VERSION`（`+` 替换为 `-`） | 镜像标签 |
| `VERSION` / `COMMIT` / `BUILD_TIME` | 与 Makefile 相同 | 版本信息 |
| `PLATFORMS` | 空（本机架构，加载到本地镜像库） | 多架构构建，必须同时 `PUSH=1` |
| `PUSH` | `0` | `1` 时推送 |
| `INCLUDE_DEMO` | `PUSH=1` 时 `0`，否则 `1` | 不指定 `SVC` 时是否包含 `test/cmd/*` 示例服务；默认不把示例镜像推送到仓库，显式 `SVC=obsdemo` 不受影响 |
| `VERIFY` | `1` | 构建后以只读根文件系统、丢弃全部 capabilities 运行 `version` 并检查运行用户 |
| `GOPROXY` | 本机 `go env GOPROXY` | 构建阶段的模块代理 |

```bash
make docker                          # 构建 services/*、apps/* 中全部带入口的模块，以及 test/cmd/* 中的示例服务
PUSH=1 make docker                   # 推送时默认跳过 test/cmd/* 示例服务（INCLUDE_DEMO=0）
make docker SVC=iotctl               # 只构建 iotctl
make docker SVC=obsdemo              # 只构建示例服务（test/cmd/obsdemo）
IMAGE_REPO=ghcr.io/linxin2429/starling PLATFORMS=linux/amd64,linux/arm64 PUSH=1 make docker SVC=iotctl
```

CI 的 build job 在每次提交时执行 `make docker`（不推送），保证统一 Dockerfile 对全部模块可用。

## 4. 在容器中运行 iotctl

```bash
docker run --rm --read-only --cap-drop ALL --network host \
  -e IOT_IOTCTL_TDENGINE__ENDPOINTS=127.0.0.1:6041 -e IOT_IOTCTL_TDENGINE__USER=root \
  -e IOT_IOTCTL_TDENGINE__PASSWORD_FILE=/run/secrets/td-root -v "$PWD/secrets/td-root:/run/secrets/td-root:ro" \
  starling/iotctl:dev tdengine status
```

写密钥文件的子命令（`kek init`、`jwt init`、`ca init` 等）需要把输出目录挂载为可写卷（如 `-v "$PWD/secrets:/work" --dir /work/pki`），并确保卷对 65532 用户可写；生产环境以 k8s Job 运行，输出目录使用 `emptyDir`，完成后由流水线写入 Secret 管理系统并清理。
