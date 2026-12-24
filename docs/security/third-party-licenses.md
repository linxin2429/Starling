# P2 第三方许可证清单

2026-12-25 按工作区的可执行入口和锁定版本复核，覆盖 [P2 交付范围](../0124-p2-implementation-plan.md)，继续跟踪 [L-32](../0021-p0-completion-handoff.md) 和 [SEC-90](../standards/security.md)。镜像内组件的抽查范围在第 2 节单列。

| 交付内容 | 核对材料 |
|---|---|
| 14 个 Linux 发布二进制 | [逐入口 Go 依赖](go-licenses.tsv)、第 1 节的内嵌资源与人工补充 |
| 自建镜像 | 对应程序、[基础镜像摘要](container-digests.tsv)、最终镜像内的软件包与数据文件 |
| 本地 Compose、演示或离线环境 | 实际包含的镜像与探针，特别是第 3 节的 AGPL 和 GPL 组件 |

[发布工作流](../../.github/workflows/release.yml) 用 syft 扫描 `bin/`，输出 SPDX JSON。该步骤不扫描镜像，也未把第三方许可原文或 NOTICE 打进发布包。仓库根目录尚无项目 LICENSE，项目授权与对外发布仍需仓库所有者决定。

## 1. Go 二进制与内嵌资源

[Go 清单](go-licenses.tsv) 逐行列出模块、锁定版本、扫描器归组的库、检测到的 SPDX 标识、模块内许可文件路径、文件 SHA-256 和使用入口。整个发布集有 **107 个第三方模块、112 份许可文件、124 条检测记录**。一个文件可覆盖多种授权，子目录也可能另有授权。多行记录不能直接解释为可以任选一种许可。

| 入口 | 第三方模块数 | 许可记录数 | 范围 |
|---|---:|---:|---|
| `apigw` | 66 | 79 | 发布 |
| `command` | 75 | 87 | 发布 |
| `connector` | 70 | 82 | 发布 |
| `data` | 78 | 90 | 发布 |
| `device` | 82 | 96 | 发布 |
| `iam` | 77 | 90 | 发布 |
| `iotctl` | 78 | 90 | 发布 |
| `pki` | 71 | 83 | 发布 |
| `processor` | 65 | 77 | 发布 |
| `product` | 72 | 84 | 发布 |
| `push` | 62 | 75 | 发布 |
| `scheduler` | 73 | 85 | 发布 |
| `script` | 63 | 77 | 发布 |
| `simulator` | 63 | 73 | 发布 |
| `obsdemo` | 56 | 67 | [演示服务](../../test/cmd/obsdemo)，依赖均已包含在发布集合中，演示程序不进发布包 |

[go-licenses](https://github.com/google/go-licenses) v2.0.1 检出 Apache-2.0 50 条、BSD-2-Clause 5 条、BSD-3-Clause 30 条、MIT 35 条、EPL-2.0 2 条、ISC 1 条、LicenseRef-MIT-Lucent 1 条。保留 TSV 原始分类，项目采用的双许可选项和人工登记的子目录许可见下文。

### 1.1 P2 新增模块与复用范围

| 入口或组件 | 锁定版本与许可证 | 复核材料 |
|---|---|---|
| `connector` 的 MQTT 引擎 | `github.com/mochi-mqtt/server/v2` v2.7.9，MIT。间接依赖 `github.com/rs/xid` v1.4.0，MIT | TSV 中的 v2.7.9 是 [本地 fork 基线](../../third_party/mochi-mqtt/README.md)。实际使用仓库中的补丁版，保留 [LICENSE.md](../../third_party/mochi-mqtt/LICENSE.md) 和补丁清单。原文与基线提交 `5b7f94bde4072edf6db62b69345f9454cae4936f` 对应的 v2.7.9 模块文件一致。 |
| `connector` 的 PROXY 协议和节点凭据 | `github.com/pires/go-proxyproto` v0.16.0、`github.com/nats-io/jwt/v2` v2.8.2、`github.com/nats-io/nkeys` v0.4.16，均为 Apache-2.0 | 前两项为新增模块，nkeys 沿用已有依赖。 |
| `script` 的 JavaScript 引擎 | `github.com/dop251/goja` v0.0.0-20261107161106-d6eaa50db8bc，MIT | 上游无版本标签，按提交锁定。另保留 [ftoa/LICENSE_LUCENE](https://github.com/dop251/goja/blob/d6eaa50db8bc/ftoa/LICENSE_LUCENE) 的朗讯许可和 [ftoa/internal/fast/LICENSE_V8](https://github.com/dop251/goja/blob/d6eaa50db8bc/ftoa/internal/fast/LICENSE_V8) 的 BSD-3-Clause。[依赖管理规范第 3 节](../standards/dependency-management.md) 单独登记了前一项的扫描标识 `LicenseRef-MIT-Lucent`。 |
| `script` 的引擎间接依赖 | `github.com/dlclark/regexp2/v2` v2.11.0，MIT。`github.com/go-sourcemap/sourcemap` v2.1.3+incompatible，BSD-2-Clause。`github.com/google/pprof` v0.0.0-20260802141513-ef3492d7dac3，[Apache-2.0](https://raw.githubusercontent.com/google/pprof/ef3492d7dac3/LICENSE) | regexp2 的 [ATTRIB](https://github.com/dlclark/regexp2/blob/v2.11.0/ATTRIB) 记录来自 Go（BSD-3-Clause）和 .NET（MIT）的代码。pprof 只引入 `profile` 包。另复用 `golang.org/x/text` v0.44.0 和 `golang.org/x/sys` v0.50.0，均为 BSD-3-Clause。 |
| 熔断器 | `github.com/sony/gobreaker/v2` v2.4.0，MIT | `command`、`processor`、`product`、`script` 和 `simulator` 的依赖树中均有该模块。 |
| 设备 SDK 与 `simulator` | `github.com/eclipse/paho.golang` v0.23.0、`github.com/eclipse/paho.mqtt.golang` v1.5.1，双许可中选用 BSD-3-Clause（Eclipse Distribution License 1.0） | 扫描器在两个根 LICENSE 上只报 EPL-2.0。按 [设备 SDK 设计附录 B](../design/device-sdk.md) 保留 [MQTT 5.0 的 edl-v10](https://github.com/eclipse/paho.golang/blob/v0.23.0/edl-v10)、[MQTT 3.1.1 的 edl-v10](https://github.com/eclipse/paho.mqtt.golang/blob/v1.5.1/edl-v10) 和 [NOTICE.md](https://github.com/eclipse/paho.mqtt.golang/blob/v1.5.1/NOTICE.md)。[SDK](../../sdk/device-go/go.mod) 是库，按引入它的模拟器统计。 |
| WebSocket | `github.com/coder/websocket` v1.8.15，ISC。`github.com/gorilla/websocket` v1.5.3，BSD-2-Clause | `push` 新引入前者。`connector`、`data`、`iotctl` 和 `simulator` 复用后者。 |

### 1.2 其他声明及内嵌资源

| 对象 | 复查结果与分发材料 |
|---|---|
| 全部入口 | Go 1.27.5 标准库和运行时使用 [Go 的 BSD-3-Clause](https://raw.githubusercontent.com/golang/go/go1.27.5/LICENSE)，随二进制保留版权、条件与免责声明。另核查工具链随附的第三方代码。 |
| `go.yaml.in/yaml/v3` v3.0.5 | 扫描器仅报 MIT。[LICENSE](https://raw.githubusercontent.com/yaml/go-yaml/v3.0.5/LICENSE) 将移植的 libyaml 文件列为 MIT，其余文件使用 Apache-2.0。保留两份许可和 [NOTICE](https://github.com/yaml/go-yaml/blob/v3.0.5/NOTICE)。 |
| `buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go` | 自动溯源 URL 缺失。已核对固定版本 `v1.36.12-20260825204119-511051f7f437.2` 的模块根 LICENSE，内容为 Apache-2.0，文件摘要见 TSV，另见 [Protovalidate 上游](https://github.com/bufbuild/protovalidate)。 |
| `apigw` 内嵌 Swagger UI | [swgui v1.8.9](https://github.com/swaggest/swgui/blob/v1.8.9/Makefile) 的 `v5emb` 带入 [Swagger UI v5.32.8](https://raw.githubusercontent.com/swagger-api/swagger-ui/v5.32.8/LICENSE) 的静态资源。两者均为 [Apache-2.0](https://raw.githubusercontent.com/swaggest/swgui/v1.8.9/LICENSE)。保留 [Swagger UI NOTICE](https://github.com/swagger-api/swagger-ui/blob/v5.32.8/NOTICE)，核对 JS 内第三方声明。关闭文档路由仍会编入资源。 |
| `iam` 内嵌数据 | [弱口令表来源](../../services/iam/internal/data/weakpw/SOURCE.md) 登记 [SecLists](https://raw.githubusercontent.com/danielmiessler/SecLists/a44ac19c0b25353b30537ffa53b6d4bb93538c91/LICENSE) 提交 `a44ac19c0b25353b30537ffa53b6d4bb93538c91`、MIT、加工过程和摘要。保留仓库版权声明，分发前单独核对原始数据集的授权范围。验证码所用 `x/image` v0.47.0 的 [basicfont 数据来源](https://github.com/golang/image/blob/v0.47.0/font/basicfont/data.go) 标为源自公有领域 X11 misc-fixed 字体。 |
| 附加声明 | 留存 AWS SDK、Smithy、Prometheus 客户端各模块、gRPC、YAML 的 `NOTICE` 或 `NOTICE.txt`，以及 `go-grpc-middleware/v2` 的 `COPYRIGHT`。逐项检查子目录，例如 AWS 与 Smithy 的 `internal/sync/singleflight` 有单独的 BSD-3-Clause。详见 [Apache-2.0 第 4 节](https://www.apache.org/licenses/LICENSE-2.0)。 |

## 2. 容器与随附工具

[25 个上游镜像的完整摘要](container-digests.tsv) 来自 [Compose](../../deploy/compose/docker-compose.yaml) 的 20 个不同引用、[测试常量](../../pkg/testutil/images.go) 增用的 2 个引用、[推送压测](../../test/load/push/run.sh) 增用的 1 个引用和 [Dockerfile](../../deploy/docker/Dockerfile) 的 2 个阶段。ZLMediaKit 与两个构建阶段已在配置中固定摘要。Toxiproxy 采用核对时 GHCR 返回的多平台清单摘要，其余值来自本机 Docker 的 `RepoDigests` 快照，标签可能被重指。表中许可对应主项目或指定程序，镜像各层须逐包复核。

| 镜像或版本 | 主项目许可及来源 | 用途 |
|---|---|---|
| `golang:1.27.5-alpine3.24` | [BSD-3-Clause](https://github.com/docker-library/golang) | 编译阶段，Alpine 工具不会随 `COPY --from=build /out/app` 复制 |
| `gcr.io/distroless/static-debian13:nonroot` | 构建项目 [Apache-2.0](https://github.com/GoogleContainerTools/distroless/blob/main/LICENSE) | 运行阶段，另核对 [Debian 数据、证书和时区包](https://github.com/GoogleContainerTools/distroless/blob/main/base/README.md) |
| `postgres:17.11` | [PostgreSQL](https://raw.githubusercontent.com/postgres/postgres/REL_17_11/COPYRIGHT) | 元数据与集成测试 |
| `valkey/valkey:8.1.11` | [BSD-3-Clause](https://raw.githubusercontent.com/valkey-io/valkey/8.1.11/COPYING) | 缓存与集成测试，保留 Valkey 与 Redis 两份声明。Go 客户端 [go-redis](https://raw.githubusercontent.com/redis/go-redis/v9.23.0/LICENSE) 为 BSD-2-Clause |
| `nats:2.15.2-alpine`、`nats:2.15.2` | [Apache-2.0](https://raw.githubusercontent.com/nats-io/nats-server/v2.15.2/LICENSE) | Compose 使用 Alpine 变体，测试使用后者 |
| `tdengine/tsdb:3.4.3.9` | [AGPLv3](https://raw.githubusercontent.com/taosdata/TDengine/ver-3.4.3.9/LICENSE) | 时序服务、初始化、测试。`data`、`iotctl`、`simulator` 使用独立授权的 [MIT 驱动](https://raw.githubusercontent.com/taosdata/driver-go/v3.8.2/LICENSE) v3.8.2 |
| `chrislusf/seaweedfs:4.52` | [Apache-2.0](https://raw.githubusercontent.com/seaweedfs/seaweedfs/4.52/LICENSE) | S3 对象存储与测试 |
| `zlmediakit/zlmediakit`，摘要以 `96182a1d07ce` 开头 | [MIT](https://raw.githubusercontent.com/ZLMediaKit/ZLMediaKit/fb3265725f0880da1f52a3cc6e6eb04bbc327fa3/LICENSE) | 媒体服务及 [GB28181 验证](../../test/spike/gb28181/compose/compose.yaml)，镜像还带有 GPL 版 FFmpeg |
| `otel/opentelemetry-collector-contrib:0.165.0` | [Apache-2.0](https://raw.githubusercontent.com/open-telemetry/opentelemetry-collector-contrib/v0.165.0/LICENSE) | 遥测采集，加 BusyBox |
| `prom/prometheus:v3.16.0` | [Apache-2.0](https://raw.githubusercontent.com/prometheus/prometheus/v3.16.0/LICENSE) | 指标 |
| `prom/alertmanager:v0.34.2` | [Apache-2.0](https://raw.githubusercontent.com/prometheus/alertmanager/v0.34.2/LICENSE) | 告警 |
| `grafana/grafana:13.2.5` | [AGPLv3](https://raw.githubusercontent.com/grafana/grafana/v13.2.5/LICENSE) | 看板 |
| `grafana/loki:3.6.20` | [AGPLv3](https://raw.githubusercontent.com/grafana/loki/v3.6.20/LICENSE) | 日志，加 BusyBox |
| `grafana/tempo:2.10.10` | [AGPLv3](https://raw.githubusercontent.com/grafana/tempo/v2.10.10/LICENSE) | 追踪，加 BusyBox |
| `busybox:1.38.0-musl` | [GPL-2.0-only](https://busybox.net/license.html) | 为上述三个本地镜像提供健康探针，另用于 [DA-9 网络隔离测试](../../test/integration/data/README.md) |
| `axllent/mailpit:v1.33.1` | [MIT](https://raw.githubusercontent.com/axllent/mailpit/v1.33.1/LICENSE) | 本地告警邮件 |
| `prometheuscommunity/postgres-exporter:v0.20.1` | [Apache-2.0](https://raw.githubusercontent.com/prometheus-community/postgres_exporter/v0.20.1/LICENSE) | PostgreSQL 指标 |
| `oliver006/redis_exporter:v1.97.0-alpine` | [MIT](https://raw.githubusercontent.com/oliver006/redis_exporter/v1.97.0/LICENSE) | Valkey 指标 |
| `natsio/prometheus-nats-exporter:0.20.3` | [Apache-2.0](https://raw.githubusercontent.com/nats-io/prometheus-nats-exporter/v0.20.3/LICENSE) | NATS 指标 |
| `natsio/nats-box:0.20.2` | [Apache-2.0](https://raw.githubusercontent.com/nats-io/nats-box/v0.20.2/LICENSE) | 本地 NATS 工具箱，随附程序见下文 |
| `amazon/aws-cli:2.39.6` | [Apache-2.0](https://raw.githubusercontent.com/aws/aws-cli/2.39.6/LICENSE.txt) | 建桶和 S3 验证 |
| `ghcr.io/open-telemetry/opentelemetry-collector-contrib/telemetrygen:v0.165.0` | [Apache-2.0](https://raw.githubusercontent.com/open-telemetry/opentelemetry-collector-contrib/v0.165.0/LICENSE) | 遥测冒烟工具 |
| `openbao/openbao:2.7.2` | [MPL-2.0](https://raw.githubusercontent.com/openbao/openbao/v2.7.2/LICENSE) | 仅集成测试使用的独立 KMS |
| `ghcr.io/shopify/toxiproxy:2.9.0` | [MIT](https://raw.githubusercontent.com/Shopify/toxiproxy/v2.9.0/LICENSE) | 仅在 PU-8 的 `blackhole` 场景启动，由[故障测试客户端](../../test/chaos/push/fault.go)通过回环 HTTP 接口控制单条 TCP 连接 |

[nats-box 构建文件](https://raw.githubusercontent.com/nats-io/nats-box/v0.20.2/Dockerfile) 还会复制四个工具。本机镜像内的 [nats 0.5.1](https://raw.githubusercontent.com/nats-io/natscli/v0.5.1/LICENSE)、[nsc 2.15.0](https://raw.githubusercontent.com/nats-io/nsc/v2.15.0/LICENSE) 和 [nk 0.4.16](https://raw.githubusercontent.com/nats-io/nkeys/v0.4.16/LICENSE) 使用 Apache-2.0，[nats-top 0.6.5](https://raw.githubusercontent.com/nats-io/nats-top/v0.6.5/LICENSE) 使用 MIT。

TDengine 的 Compose 配置启用 `taosd` 和 `taosAdapter`。镜像内两个程序均报告 3.4.3.9，分别对应 TDengine 社区服务端和 REST / WebSocket 适配器。[适配器上游](https://raw.githubusercontent.com/taosdata/taosadapter/main/LICENSE) 声明 MIT，但镜像中其 Go 模块版本为 `(devel)` 且启用 CGO。交付前核对适配器对应源码、原生库以及镜像中虽未启用但随附的其他组件。

### 2.1 业务镜像的 Debian 包

P1 在 `b4ec65d` 抽查 Linux amd64 构建的 7 个自有镜像，除最后的应用层外，13 个基础层的标识完全相同。从 `docker image save` 归档中读取 `/var/lib/dpkg/status.d/<包>` 和 `/usr/share/doc/<包>/copyright`，得到以下 6 个包的版本和声明。链接供定位 Debian 项目，版本以当时镜像内的记录为准。P2 复核了 25 个上游镜像摘要。新增服务镜像及实际交付平台还需按各自制品逐层复核。

| Debian 包 | 镜像内版本 | 随附文件的声明 |
|---|---|---|
| [base-files](https://packages.debian.org/trixie/base-files) | `13.8+deb13u7` | GPL-2.0-or-later，所附若干许可证文本另有原文复制条款 |
| [netbase](https://metadata.ftp-master.debian.org/changelogs/main/n/netbase/netbase_6.5_copyright) | `6.5` | GPL-2.0-only |
| [tzdata、tzdata-legacy](https://packages.debian.org/trixie/tzdata) | `2026f-0+deb13u1` | 随附声明为公有领域 |
| [media-types](https://metadata.ftp-master.debian.org/changelogs/main/m/media-types/media-types_13.0.0_copyright) | `13.0.0` | 版权字段为 `public-domain`，许可字段为 `ad-hoc`，保留原说明 |
| [ca-certificates](https://packages.debian.org/trixie/ca-certificates) | `20250419+deb13u1` | Debian 打包文件为 GPL-2.0-or-later，Mozilla 证书数据为 MPL-2.0 |

这些字段描述上游包内不同文件的授权。分发镜像时按最终保留的文件复核适用声明及源码交付范围，保留对应 `copyright` 和 `/usr/share/common-licenses/` 材料。

## 3. 重点复核与分发交接

- **AGPL 服务**。依照 [ADR-0005](../adr/0005-tdengine-time-series-storage.md) 与 [ADR-0011](../adr/0011-observability-standard-stack.md)，TDengine、Grafana、Loki、Tempo 独立运行，不修改上游程序源码、不链接进 Go 程序。若交付镜像或离线包，按实际版本核对声明和对应源码提供方式。若改变部署方式或修改程序，重新评审，特别核对修改版向远程交互用户提供对应源码的要求。见 [AGPLv3 第 6、13 节](https://spdx.org/licenses/AGPL-3.0-only.html)。
- **BusyBox**。Compose 的三个 `dockerfile_inline` 分别把探针复制到 `starling-local/otel-collector-contrib:0.165.0`、`starling-local/loki:3.6.20`、`starling-local/tempo:2.10.10` 的 `/usr/local/bin/busybox`。三个文件与源镜像 `/bin/busybox` 的 SHA-256 均为 `3d366d1a2e500f188f0fe72e5fa2020db800c3f1654c697e55026c565f642a42`（Linux amd64）。按 [0006](../0006-local-compose-stack.md) 仅本地构建。若转交这些镜像，即使未改探针，也要核对 [GPLv2 第 3 节](https://spdx.org/licenses/GPL-2.0-only.html) 的适用交付方式，准备对应源码、构建配置、补丁和脚本，并检查静态链接的 musl 等声明。
- **FFmpeg**。ZLMediaKit 镜像的 OCI 版本提交为 `fb3265725f0880da1f52a3cc6e6eb04bbc327fa3`，许可证标签为 `NOASSERTION`。实查 Linux amd64 镜像内 `ffmpeg -version` 和 `ffmpeg -L`，`6.1.1-3ubuntu5` 启用 `--enable-gpl` 并声明 GPL-2.0-or-later。随镜像交付时另备 FFmpeg 和编解码依赖的材料，参照 [FFmpeg 授权说明](https://ffmpeg.org/legal.html)。
- **责任与留档**。依赖维护者更新版本、摘要及许可证差异。发布负责人按实际制品和平台生成 SBOM，汇集 LICENSE、版权、NOTICE 与对应源码材料，记录镜像摘要和复核结果。授权不清、需修改受限组件或改变分发方式时，先交仓库所有者和合规负责人确认。清单本身不能代替许可证原文或分发审批。

## 4. 复查与更新

在仓库根目录运行。工具从 [tools/go.mod](../../tools/go.mod) 固定版本安装。脚本默认 Linux amd64、`CGO_ENABLED=0`，按 `apps/*/cmd/*`、`services/*/cmd/*` 和 `test/cmd/*` 扫描。它显式设置 GOROOT，按 `go list -deps` 核对模块归属、版本和缺项，缺失或未识别的许可会使生成失败。扫描器可能省略版本末尾的 `+incompatible`，TSV 仍记录 `go list` 返回的完整版本。本地替换会让扫描器将版本报为 `Unknown`，脚本只接受上表中的 mochi 版本、仓库内替换路径与 MIT 文件。

```bash
mkdir -p tmp
make license-check
scripts/third-party-licenses-test.sh
scripts/third-party-licenses.sh >tmp/go-licenses.tsv
diff -u docs/security/go-licenses.tsv tmp/go-licenses.tsv
GOWORK=off GOARCH=arm64 scripts/third-party-licenses.sh >tmp/go-licenses-arm64.tsv
diff -u docs/security/go-licenses.tsv tmp/go-licenses-arm64.tsv
```

使用 `make build` 和 `go version -m bin/<入口>` 核对二进制中的实际模块与替换路径。`go-licenses save` v2.0.1 会在 goja 的 `ftoa` 目录报告未知许可，不能完整导出本次清单。用以下 Bash 命令按 TSV 逐份复制并校验许可原文，同时汇集模块根目录的补充声明。执行前先确认上面的清单比对通过。内嵌数据、Swagger UI、工具链中的第三方代码及镜像材料仍需按前文另行核对。

```bash
set -euo pipefail
mkdir -p tmp
out=$(mktemp -d "$PWD/tmp/p2-notices.XXXXXXXX")
cp "$(go env GOROOT)/LICENSE" "$out/GO-LICENSE"
while IFS=$'\t' read -r mod version library spdx file sum entries; do
  [[ "$mod" == module || "$entries" == obsdemo ]] && continue
  dir=$(go list -m -f '{{.Dir}}' "$mod")
  dest="$out/modules/$mod"
  test -n "$dir"
  mkdir -p "$dest/$(dirname "$file")"
  if [[ ! -f "$dest/$file" ]]; then cp "$dir/$file" "$dest/$file"; fi
  actual=$(sha256sum <"$dest/$file")
  test "${actual%% *}" = "$sum"
  for name in NOTICE NOTICE.txt NOTICE.md COPYRIGHT ATTRIB PATENTS edl-v10; do
    if [[ -f "$dir/$name" && ! -f "$dest/$name" ]]; then cp "$dir/$name" "$dest/$name"; fi
  done
done <docs/security/go-licenses.tsv
printf '%s\n' "$out"
```

镜像快照可用以下 Bash 片段复查。Toxiproxy 通过 Docker Buildx 查询 GHCR 多平台清单，无需拉取镜像层。其余未固定摘要的镜像须事先在本地缓存标记版本。测试用 `ServiceRuntimeImage` 与 Dockerfile 的运行镜像共用摘要，从 Dockerfile 取完整引用。

```bash
set -euo pipefail
mkdir -p tmp
(
  {
    awk '($1 == "image:" || $1 == "FROM") && $2 !~ /^starling(-local)?\// {print $2}' \
      deploy/compose/docker-compose.yaml test/spike/gb28181/compose/compose.yaml
    awk -F'"' '/Image = "[^"]+"$/ {print $2}' pkg/testutil/images.go
    awk '$1 ~ /^ghcr[.]io\// {print $1}' test/load/push/run.sh
    awk -F= '/^ARG .*_IMAGE=/ {print $2}' deploy/docker/Dockerfile
  } | LC_ALL=C sort -u | {
    printf 'image\tdigest\n'
    while read -r ref; do
      case "$ref" in
        *@sha256:*) digest=${ref##*@} ;;
        ghcr.io/shopify/toxiproxy:*)
          digest=$(docker buildx imagetools inspect "$ref" --format '{{ .Manifest.Digest }}') ;;
        *) repo=$(docker image inspect --format '{{index .RepoDigests 0}}' "$ref")
           digest=${repo##*@} ;;
      esac
      [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]
      printf '%s\t%s\n' "${ref%@*}" "$digest"
    done
  }
) >tmp/container-digests.tsv
diff -u docs/security/container-digests.tsv tmp/container-digests.tsv
```

更新时同时检查 [依赖管理规范第 3 节](../standards/dependency-management.md)。`make license-check` 还对工作区模块执行 `forbidden,restricted` 检查。汇编、内嵌资源、SSPL、Business Source License 和附加条款仍需人工复核。开发工具、测试框架及仅用于验证的代码不计入发布二进制清单。核对差异后同步更新清单与改动记录，删除临时文件。
