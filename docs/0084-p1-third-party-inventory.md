# 0084 登记 P1 运行时和构建产物的第三方许可证清单

| 项目 | 内容 |
|---|---|
| 编号 | 0084 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [L-32](0021-p0-completion-handoff.md)、[0079](0079-go-security-patch.md) |

## 一、计划

### 1.1 背景与目标

明确 P1 Go 二进制、容器和本地组件使用的第三方软件版本、许可证、例外及分发前需复核的材料。

### 1.2 范围

- 在 `docs/security/` 登记有版本与来源的清单及合规交接。提供独立的 Go 依赖清单生成脚本，区分发布物、内嵌资源、示例程序、镜像与测试依赖。
- 不改业务、配置、构建流程或依赖，不替项目选许可证，不做法律结论或外部发布。

### 1.3 方案要点

将各入口的 `go-licenses report` 与 `go list -deps` 对齐，保留模块版本、许可证路径及 SHA-256，合并相同记录。人工检查模块 LICENSE、NOTICE 与内嵌资源，再对照 Compose、容器基础镜像与随附工具的官方来源。明确 AGPL、GPL 与扫描限制。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 各 P1 服务与 iotctl 的依赖清单 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 仅文档与必要的本地核对脚本 |

### 1.5 风险与回滚

依赖升级或镜像标签变化会使清单过时。升级时重新生成并核验来源，保留需维护者复核的事项。回滚本次提交仅移除记录、清单及脚本，不影响已有构建与运行。

### 1.6 验证方式

执行 `make license-check`，运行 `scripts/third-party-licenses.sh` 并用 `diff` 核对输出，比较工作区与 `GOWORK=off` 的模块版本。按镜像引用逐项核验清单和上游许可原文，运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0084-p1-third-party-inventory.md` | 本记录 |
| 新增 | [docs/security/third-party-licenses.md](security/third-party-licenses.md) | 发布程序、嵌入数据、独立服务、探针与随附工具的许可来源及交接步骤 |
| 新增 | [docs/security/go-licenses.tsv](security/go-licenses.tsv) | 逐模块、版本、许可文件摘要和入口的检测结果 |
| 新增 | [docs/security/container-digests.tsv](security/container-digests.tsv) | 24 个上游镜像的声明摘要或本次核对快照 |
| 新增 | [scripts/third-party-licenses.sh](../scripts/third-party-licenses.sh) | 合并各入口的扫描结果，按模块依赖核对缺项和版本 |
| 修改 | 无 | 无 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 扫描器仅为 `go.yaml.in/yaml/v3` 报告 MIT，人工核对发现 [该版本的 LICENSE](https://raw.githubusercontent.com/yaml/go-yaml/v3.0.5/LICENSE) 还列出 Apache-2.0。保留扫描输出，另行补录人工复核结果。Buf 生成模块无法自动解析许可证 URL，清单统一记录本地实际匹配的文件路径与摘要。
- 额外核验 ZLMediaKit 镜像内的 FFmpeg。镜像标签没有声明整镜像许可，实际 FFmpeg 使用了 [GPL 构建选项](https://ffmpeg.org/legal.html)，已单独登记。没有引入新依赖。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make license-check`、`go-licenses report` | 已知样本与 11 个模块通过。6 个发布入口按库和 SPDX 标识与 0079 的报告一致，合计 95 个模块、98 份许可文件、110 条记录。演示入口的 67 条记录都已覆盖 |
| `scripts/third-party-licenses.sh`、`GOWORK=off` 下分别设置 `GOARCH=amd64` 和 `GOARCH=arm64` 后重跑，再用 `diff -u` 比较 | 工作区重复生成及两种架构的独立模块扫描结果逐字节一致 |
| `make build BIN_DIR="$PWD/tmp/audit/bin"`、`CGO_ENABLED=0 go build -trimpath -o tmp/audit/bin/obsdemo ./test/cmd/obsdemo`、逐入口执行 `go version -m` | 7 个 Linux amd64 二进制的第三方模块及版本与各自 `go list -deps` 及 TSV 一致。未运行 arm64 二进制 |
| `bash -n`、`koalaman/shellcheck:v0.11.0`、临时目录中的扫描器替身 | 语法与静态检查通过。空报告、漏掉模块、版本错配、未知许可、缺少许可证文件均返回非零且未输出半份清单 |
| `go-licenses save`、按文档执行许可材料汇集命令 | 98 份许可文件的 SHA-256 均与 TSV 一致，8 份 NOTICE。另补入 Go LICENSE 和中间件 COPYRIGHT，总计 108 个文件 |
| 文档中的镜像核对命令、`docker image inspect`、独立只读容器内执行 `busybox sha256sum`、`ffmpeg -version` 和 `ffmpeg -L` | 清单 24 个引用与摘要一致。3 份探针与源文件摘要相同，FFmpeg 6.1.1-3ubuntu5 明示 GPL-2.0-or-later |
| `nats --version`、`nats-top --version`、`nsc --version`、对镜像内的 `nk` 执行 `go version -m` | 核对本地 NATS 工具箱内 4 个程序的实际版本和上游许可，单独登记 MIT 的 nats-top |
| `docker image inspect`、`docker image save`、`taosd -V`、`taosadapter --version` | 7 个自有镜像共享 13 个基础层，记录其中 6 个 Debian 包的版本与版权文件。核验 TDengine 社区版与适配器均为 3.4.3.9 |
| `make ci` | 静态检查、253 份 Markdown、305 张 Mermaid 图、全仓竞态单测、17 项脚本测试、覆盖率和密钥扫描均通过。pkg 96.46%，protocol 98.89%，无新增业务 Go 语句 |

合入 0083 后再次执行 `make ci` 和许可证文档中的清单比对。Linux amd64 工作区和 arm64 独立模块的 110 条 Go 许可记录均与版本库逐字节一致，核对的 24 个容器引用与摘要均一致。

### 2.4 遗留问题与后续事项

L-32 在本次核对范围内已有清单。对外分发前仍需仓库所有者确定项目本身的许可证，发布负责人按实际制品补齐内嵌资源授权、镜像逐包 SBOM、许可公告及适用的对应源码材料。未变更发布流程，未发布制品。
