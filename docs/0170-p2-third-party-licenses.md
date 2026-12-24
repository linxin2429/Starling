# 0170 P2 第三方依赖许可证盘点

| 项目 | 内容 |
|---|---|
| 编号 | 0170 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[依赖管理规范](standards/dependency-management.md)、[script 附录 B.4](design/script.md)、[许可证清单](security/third-party-licenses.md) |

## 一、计划

### 1.1 背景与目标

P2 增加数据面服务、模拟器和设备 SDK，并以本地 fork 修补 MQTT 引擎。核对交付入口实际链接的第三方模块、版本和许可证文件，保留可复查的摘要和入口映射。

### 1.2 范围

- 更新 `scripts/third-party-licenses.sh`、配套的回归验证、`docs/security/go-licenses.tsv` 和 `docs/security/third-party-licenses.md`。
- 核对 SDK 的运行时依赖与各可执行文件的区别。复核 goja 的子目录许可、regexp2 的 ATTRIB、gobreaker、mochi fork 及其余新增依赖。
- 依赖选型和引入理由归属对应改动记录。不修改模块、构建流程、部署镜像或第三方代码。

### 1.3 方案要点

按目标入口核对 `go list` 和固定版本 go-licenses 的输出。仅对已知的 `+incompatible` 版本后缀差异做归一化，保留完整锁定版本。验证本地替换指向的源码和许可文件。未识别、丢失或版本冲突时明确失败，不写出不完整清单。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | P2 交付入口的依赖盘点 |
| API / proto、数据库、迁移和事件 | 无 |
| 配置 / 部署 | 无运行时改动，补充分发前应复核的声明和归档步骤 |

### 1.5 风险与回滚

并行合入时入口与依赖可能变化。分别检查工作区和独立模块解析结果，最终按合入后的依赖图重算并核对。回滚时先还原对应模块或版本，再按该版本的脚本重新生成清单。

### 1.6 验证方式

执行 Shell 语法和回归检查，复核入口统计、许可证摘要及异常分支。对可构建入口验证只读模式及许可证扫描，最后由主流程运行合并后的全仓门禁。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0170-p2-third-party-licenses.md` | 本记录 |
| 新增 | `scripts/third-party-licenses-test.sh` | 模拟工具输出，覆盖版本、路径、归并、文件摘要和错误处理 |
| 修改 | `scripts/third-party-licenses.sh` | 保留完整模块版本，仅接受登记过的 mochi 本地替换 |
| 修改 | `docs/security/go-licenses.tsv` | 收录 14 个发布程序和 1 个演示程序对应的 107 个第三方模块、112 份许可文件及 124 条扫描记录 |
| 修改 | `docs/security/container-digests.tsv` | 补录推送故障测试的 Toxiproxy 镜像索引摘要 |
| 修改 | `docs/security/third-party-licenses.md` | 补充依赖、双许可选项、子目录声明与镜像复查命令 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

原有的 `go-licenses save` v2.0.1 不能完整导出 goja 的 `ftoa` 朗讯许可。按依赖管理规范第 3 节的人工登记保留扫描分类，改用 TSV 列出的文件和摘要逐项归档，另收集 NOTICE 等补充材料。该流程不改变 `make license-check` 的门禁。本次没有新增第三方依赖。

[0166](0166-p2-load.md) 在推送压测脚本中直接启动 Toxiproxy。原镜像复查只读 Compose、测试常量与 Dockerfile，会漏掉该引用。已补充该脚本的镜像提取和 GHCR 复查步骤。

| 依赖 | 版本与许可 | 用途 | 维护状态 | 备选方案 | 引入位置 |
|---|---|---|---|---|---|
| `ghcr.io/shopify/toxiproxy` | 2.9.0，[MIT](https://raw.githubusercontent.com/Shopify/toxiproxy/v2.9.0/LICENSE) | 按 [TEST-44](standards/testing.md) 验证单条 TCP 连接双向黑洞 | 上游仍在维护，2026 年 10 月[发布 v2.13.0](https://github.com/Shopify/toxiproxy/releases/tag/v2.13.0) | 终止进程会中断连接，无法模拟连接保持期间的数据丢失 | [推送压测](../test/load/push/run.sh)，只在 `blackhole` 场景启用 |

工作区同步后，script 间接引入的 `github.com/google/pprof` 随之更新到 `v0.0.0-20260802141513-ef3492d7dac3`，原许可及文件摘要保持不变。

### 2.3 验证结果

- 分别对两份脚本执行 `bash -n`，执行 `scripts/third-party-licenses-test.sh`，正常归并及 12 种异常均通过。
- 执行 `scripts/third-party-licenses.sh` 生成 Linux amd64 清单。逐行核对模块路径、版本及许可摘要，另用 `cmp` 确认 mochi 的 `LICENSE.md` 与原始 v2.7.9 一致。
- 工作区完成两轮依赖整理后，重跑 `scripts/third-party-licenses.sh` 和 `GOWORK=off GOARCH=arm64 scripts/third-party-licenses.sh`。两次输出均与更新后的 `docs/security/go-licenses.tsv` 逐字节一致。扫描前后核对 `go.work` 和各模块的 `go.mod` 摘要，均未变化。
- 在工作区执行 `go-licenses check --disallowed_types=forbidden,restricted --ignore github.com/linxin2429/Starling ./sdk/device-go/... ./apps/simulator/cmd/simulator ./services/script/cmd/script github.com/mochi-mqtt/server/v2`，通过。工具提示部分汇编依赖不能自动检查，扫描报告还提示无法定位 Buf 生成模块和本地 mochi 替换的上游许可链接。已按模块本地原文核对路径与 SHA-256。
- 实测清单第 4 节的归档及镜像复查命令。归档包含 112 份与 TSV 摘要一致的文件，另收集 Go 许可和 22 份补充材料。更新后 25 个上游镜像摘要与 `docs/security/container-digests.tsv` 一致。
- 在 `services/script` 分别按工作区 amd64 与 `GOWORK=off` arm64 执行 `go list -mod=readonly -deps ./cmd/script`，两者均只引入 pprof 的 `profile` 包。逐项核对全部 15 个入口的模块版本及 112 份许可原文摘要。
- 使用 `docker buildx imagetools inspect` 核对 Toxiproxy 2.9.0，原始清单 SHA-256 与 GHCR 报告的摘要一致。DA-9 一次性测试集群和本地 Compose 缓存中的 BusyBox 1.38.0-musl 同名标签指向不同的索引，两者的 Linux amd64 清单均只含同一镜像层 `sha256:2013d9003084f2b08cdcfc2acfdee4905f1bdf086ba87b5e16637e92443bbc4d`。
- 按仓库配置使用 `markdownlint-cli2` v0.24.0 检查本记录和许可证清单，零告警。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

若合入时还有模块版本、构建入口或镜像引用变化，按变更后的依赖图重新核对。对外发布前仍需按交付物补充内嵌资源、镜像各层的声明及对应源码材料。
