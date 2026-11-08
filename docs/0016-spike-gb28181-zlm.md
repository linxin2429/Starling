# 0016 技术验证③：sipgo + ZLMediaKit 完成 GB28181 注册、目录与点播

| 项目 | 内容 |
|---|---|
| 编号 | 0016 |
| 日期 | 2026-11-08 |
| 阶段 | P0 |
| 状态 | 已完成 |
| 关联 | 设计文档 §2（video）、§6（video 功能）、§10（P0 技术验证③）；`docs/0004-project-handoff.md` §3.5.1；ADR-0022 |

## 一、计划

### 1.1 背景与目标

设计文档 §10 要求 P0 完成四项技术验证，其中第③项是「sipgo + ZLMediaKit 完成 GB28181 点播」。P9 的 video 服务会以此为基础设计信令与媒体调度，需要在 P0 就确认：

- sipgo 能否承担 GB28181 信令：REGISTER（含摘要认证）、心跳、MANSCDP 目录查询（GB2312 编码）、INVITE 点播与 BYE；
- ZLMediaKit 的 `openRtpServer` / `startSendRtp` / `connectRtpServer` 能否支撑 UDP、TCP 被动、TCP 主动三种媒体传输模式；
- 主 ZLM 收到 PS 流后，流是否在线、能否以 HTTP-FLV 播放。

目标：给出可复现的端到端验证代码与实测结论（ADR-0022），并据此给出 P9 video 服务的设计建议。

### 1.2 范围

- 做：
  - `test/spike/gb28181/`：平台侧 SIP 服务原型、模拟设备（Go SIP UA）、ZLM HTTP API 客户端、MANSCDP（GB2312）编解码、GB28181 SDP、SSRC、服务端摘要认证、HTTP-FLV 校验；
  - 单元测试（表驱动、进程内回环 SIP 信令 + 媒体替身）与 fuzz 测试（MANSCDP、SDP、FLV 解析）；
  - 端到端验证测试（build tag `spike`）：自建 compose（项目名 `iot-spike-gb28181`），两个 ZLM 实例（主 ZLM 收流，ZLM-2 模拟摄像头）+ ffmpeg 容器现场生成测试视频源；
  - Makefile 新增 `spike-gb28181` 目标，运行结束后清理容器、网络与卷；
  - `.golangci.yml` 的 `run.build-tags` 增加 `spike`，同步修改测试规范（TEST-47 与分层表）；
  - ADR-0022 记录实测结果、TCP/UDP 媒体传输模式结论、问题与 P9 设计建议，更新 ADR 索引；
  - CHANGELOG 追加条目。
- 不做：
  - video 服务本身、`protocol/gb28181` 正式库（P9）；
  - 回放、下载、PTZ、订阅、级联、语音对讲（P9）；
  - 把 spike 纳入 `make ci`（依赖 Docker 与 ZLM 镜像，单独按目标运行）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph HOST["测试进程（宿主机回环地址）"]
    P["Platform<br/>sipgo 服务端"]
    D["Device<br/>sipgo UA"]
  end
  subgraph NET["compose 项目 iot-spike-gb28181"]
    ZM["zlm-main<br/>openRtpServer 收流"]
    ZC["zlm-cam<br/>模拟摄像头"]
    F["camsrc<br/>ffmpeg 生成 H.264 + G.711A"]
  end
  D -- "REGISTER / MESSAGE" --> P
  P -- "MESSAGE Catalog / INVITE / BYE" --> D
  P -- "HTTP API" --> ZM
  D -- "HTTP API startSendRtp" --> ZC
  F -- "RTSP 推流" --> ZC
  ZC -- "RTP/PS（UDP / TCP）" --> ZM
  HOST -- "HTTP-FLV 拉流校验" --> ZM
```

- 信令全部运行在测试进程内（127.0.0.1 随机端口）；媒体只在 compose 网络内流动，两个 ZLM 的 HTTP 端口映射到 127.0.0.1 的随机端口，不与本地全栈或其他任务冲突。
- ZLM 镜像使用交接文档固定的 digest；API secret 在每次运行时随机生成并注入容器，不入库。
- 点播流程：平台分配 SSRC → 主 ZLM `openRtpServer`（带 SSRC 过滤）→ INVITE（SDP 含 `y=`）→ 设备应答 → ACK 后设备调用 ZLM-2 `startSendRtp`（TCP 主动模式下设备先 `startSendRtpPassive` 监听，平台收到应答后调用 `connectRtpServer`）→ `getMediaList` 确认在线 → 拉取 HTTP-FLV 解析出 AVC 关键帧 → BYE → 关闭收流端口。
- 新增依赖（test 模块）：`github.com/emiago/sipgo`（BSD-2-Clause）、`github.com/icholy/digest`（MIT）、`golang.org/x/text`（BSD-3-Clause），版本实测后写入「实际改动」。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | `.golangci.yml` 增加 build tag `spike`；Makefile 新增 `spike-gb28181`；`test/spike/gb28181/compose/` 下的验证专用 compose 与 ZLM 配置 |

### 1.5 风险与回滚

- ZLM 镜像体积较大（约 1.4GB），首次运行需拉取；镜像已在本机缓存。
- 端到端测试依赖 Docker，耗时较长，因此不纳入 `make ci`。
- 回滚：删除 `test/spike/gb28181/`、ADR-0022 与本记录，撤销 Makefile、`.golangci.yml`、测试规范、ADR 索引、CHANGELOG 与 test 模块 go.mod 的改动。

### 1.6 验证方式

- `make ci` 全绿（含新增包的单元测试与 fuzz 种子语料）；
- `make spike-gb28181` 通过，结束后 `docker ps -a`、`docker network ls`、`docker volume ls` 中没有 `iot-spike-gb28181` 残留；
- 实测数据（注册、目录、三种传输模式的出流时延等）写入 ADR-0022。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `test/spike/gb28181/doc.go` | 包说明 |
| 新增 | `test/spike/gb28181/gbid.go` | 国标编码校验、类型码、SIP 域、SSRC 生成与解析、ZLM 流 ID |
| 新增 | `test/spike/gb28181/manscdp.go` | MANSCDP 报文类型与 GB2312 编解码（GBK 编码、GB18030 解码；声明 GB 系列时只有非 ASCII 字符全属中文区段的合法 UTF-8 才按 UTF-8 处理） |
| 新增 | `test/spike/gb28181/sdp.go` | GB28181 SDP 生成与解析（`y=`、`f=`、`a=setup`、TCP/RTP/AVP） |
| 新增 | `test/spike/gb28181/digest.go` | 服务端摘要认证（HMAC nonce 绑定信令源地址、一次性 nonce 存储、凭证 uri 与 Request-URI 一致、stale、用户名与 From 绑定） |
| 新增 | `test/spike/gb28181/zlm.go` | ZLMediaKit HTTP API 客户端（POST 表单、secret 不进 URL、`code` 检查） |
| 新增 | `test/spike/gb28181/flv.go` | HTTP-FLV 标签读取与可播放判定 |
| 新增 | `test/spike/gb28181/media.go` | 点播模式、MediaServer / MediaSender 抽象与 ZLM 实现 |
| 新增 | `test/spike/gb28181/endpoint.go` | sipgo UA 封装：UDP/TCP 同端口监听、源地址路由、监听就绪等待 |
| 新增 | `test/spike/gb28181/platform.go`、`play.go` | 平台侧：注册鉴权、心跳、目录聚合、点播编排与回滚、设备挂断处理；MESSAGE / BYE 校验注册源地址 |
| 新增 | `test/spike/gb28181/device.go`、`device_call.go` | 模拟设备：注册、心跳、目录分片、INVITE 应答与 ACK 后发流、BYE；可模拟应答 SSRC 与邀请不一致 |
| 新增 | `test/spike/gb28181/*_test.go`（7 个） | 单元测试（表驱动，进程内回环信令 + 媒体替身）与 3 个 fuzz 目标（MANSCDP、SDP、FLV） |
| 新增 | `test/spike/gb28181/gb28181_spike_test.go` | 端到端验证（build tag `spike`） |
| 新增 | `test/spike/gb28181/compose/compose.yaml`、`compose/zlm.ini` | 验证专用 compose（项目 `iot-spike-gb28181`）与 ZLM 公共配置 |
| 新增 | `test/spike/gb28181/run.sh` | 启动 compose、注入环境变量、运行验证、清理 |
| 新增 | `docs/adr/0022-gb28181-sipgo-zlm-verification.md` | 验证结论（状态：提议） |
| 新增 | `docs/0016-spike-gb28181-zlm.md` | 本改动记录 |
| 新增 | `test/go.sum` | test 模块依赖校验和 |
| 修改 | `test/go.mod` | 新增依赖与本地模块 replace（`pkg`、`api`）；rebase 到最新 main 后 `make tidy` 同步 pkg 的新依赖（`go-cmp` v0.7.0；合并时间接依赖 `gotest.tools/v3` 已被 tidy 移除） |
| 修改 | `Makefile` | 新增「技术验证」分组与 `spike-gb28181` 目标 |
| 修改 | `.golangci.yml` | `run.build-tags` 增加 `spike`，使验证代码受 lint 检查（合并时 main 上的 0015 已先加入，最终无重复改动） |
| 修改 | `docs/standards/testing.md` | 分层表中技术验证改用 `spike` tag；TEST-47 与检查清单改为三个 tag（合并时以 main 上 0015 的表述为准，只补充 `make spike-gb28181` 示例） |
| 修改 | `docs/adr/README.md` | 登记 ADR-0022 与主题索引（下一个编号沿用 main 上的 0024） |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

**新增第三方依赖**（均在 test 模块，`GOWORK=off go get` 添加，版本以 `go list -m -versions` 与上游仓库核实）：

| 依赖 | 版本 | 许可证 | 维护状态 | 理由 |
|---|---|---|---|---|
| `github.com/emiago/sipgo` | v1.7.2（2026-11-02 发布，当前最新） | BSD-2-Clause | 未归档，2026-11 仍有提交，约 1.1k star | 设计文档 §2 选定的 SIP 栈：传输、事务、对话 |
| `github.com/icholy/digest` | v1.2.0（2026-07-28，当前最新） | MIT | 未归档；sipgo 本身也依赖它 | 解析质询 / 凭证并计算摘要，服务端校验复用同一实现 |
| `golang.org/x/text` | v0.43.0（当前最新，与 pkg 模块一致） | BSD-3-Clause | Go 官方扩展库 | GBK / GB18030 编解码 |
| `github.com/stretchr/testify` | v1.12.1（与 pkg 模块一致） | MIT | 活跃 | 测试断言（仓库已在用） |

间接依赖：`github.com/gobwas/ws`（MIT）、`github.com/gobwas/httphead`、`github.com/gobwas/pool`（MIT，sipgo 的 WebSocket 传输）、`github.com/google/uuid`（BSD-3-Clause）。镜像沿用交接文档固定的 ZLM digest，测试源 ffmpeg 直接使用该镜像内置的 ffmpeg 6.1.1，未引入新镜像。

### 2.2 与计划的偏差

1. **sipgo 就绪竞态的规避**（计划外）：sipgo 在 `ServeUDP` 协程内部才把监听套接字登记到连接池，立即以监听地址为源发送请求会报 `address already in use`。`endpoint.serve` 在启动后轮询连接池直到登记完成。问题已写入 ADR-0022。
2. **平台点播先登记会话再发 ACK**（计划外）：单测重复运行时发现设备在 ACK 后立即 BYE 会得到 481，修正后写入 ADR-0022 的落地约定。
3. **ADR 状态为「提议」**：结论需要仓库所有者评审后再改为「已接受」，这是 ADR 流程的要求，不是遗漏。
4. **rebase 到最新 main**：main 已合入 0006 / 0007 / 0010 / 0011 / 0012（含 ADR-0023、pkg 新依赖与 CI 流水线），`CHANGELOG.md` 与 `docs/adr/README.md` 冲突已手工合并（本条目放在 `Added` 末尾、`Security` 之前）（ADR-0022 按编号排在 ADR-0023 之前，「下一个编号」沿用 main 的 0024），`test/go.mod` / `go.sum` 重新 `make tidy`。
5. **审查修复**（计划外，均已同步到 ADR-0022）：
   - 摘要认证防重放：nonce 增加随机数并在 HMAC 中绑定信令源地址（UDP 源地址 / TCP 连接对端）；凭证 `uri` 必须与 Request-URI 一致；新增 `NonceStore` 与进程内 `MemoryNonceStore`，nonce 认证成功一次后即失效（P9 用 Valkey `SET NX`）；源地址不符回 401 重新质询并计入认证失败。ADR 约定 6 写明重放风险与三条必需缓解，问题清单新增第 14 条。
   - 来源校验：注册后设备的 MESSAGE 必须来自注册源地址与传输协议，BYE 必须来自发起点播时记录的设备源地址，否则 403 并计数（`PlatformStats.SourceRejects`）；ADR 约定 5 与问题 15。
   - SSRC：ADR 约定 3 写明按 ZLM 节点在 Valkey 全局分配并检查占用、流 ID 不只依赖 SSRC（问题 16）；新增单测与端到端用例覆盖「设备应答 SSRC 与邀请不同 → `updateRtpServerSSRC`」路径（UDP、TCP 被动均在真实 ZLM 上通过）。
   - MANSCDP 解码：约 14% 的 GB2312 汉字的 GBK 编码本身是合法 UTF-8（如「路」= C2 B7 =「·」），改为只有非 ASCII 字符全部属于中文区段的合法 UTF-8 才按 UTF-8 处理，其余按 GB18030；新增短 GBK 用例；ADR 约定 7 写明残余风险并要求 P9 支持按设备配置编码。
   - 拆除竞态：`ZLMSender.Stop` 把 `stopSendRtp` 的 `code=-1` 视为已停止；ADR 新增约定 12 与问题 13。
   - 时延测量：等待流上线的轮询间隔由 50ms 改为 5ms，ADR 注明测量分辨率；用 zlm-main 日志定位 TCP 主动约 1s 的来源（H264 轨道约 0.88s 后才就绪，疑似模拟摄像头发送起点不在关键帧），改写问题 8 与模式结论，不再把它当作模式的固有开销。
6. **合并入 main 时再次 rebase**（基线 `dc7c5c6`，main 已合入 0008 / 0009 / 0013 / 0014 / 0015，含 ADR-0019 / ADR-0021 与 `spike` tag）：
   - `CHANGELOG.md`：双方条目都保留，本条目放在 `Added` 末尾、`Fixed` 之前；条目中「新增 build tag `spike`」改为「测试规范 TEST-47 补充 `make spike-gb28181`」，因为该 tag 已由 0015 引入。
   - `docs/adr/README.md`：ADR-0022 排在 ADR-0021 与 ADR-0023 之间；主题索引合并 0019、0021、0022；「下一个可用编号」仍为 0024，预留说明只剩 0020（mochi-mqtt）。
   - `docs/standards/testing.md`：分层表与 TEST-47 采用 main（0015）的表述，补充 `make spike-gb28181`（改动记录 0016）示例。
   - `Makefile`：main 已有「技术验证」分组（`spike-lwm2m`），删除本分支重复的 `##@ 技术验证` 标题，`spike-gb28181` 目标并入该分组。
   - `.golangci.yml`：双方都加入了 `spike`，自动合并后只保留一份。
   - `test/go.mod` / `go.sum`：以 main 为基础补入 `sipgo`、`icholy/digest`、`go-cmp`、`golang.org/x/text` 直接依赖，`go.sum` 取并集后 `make tidy`；版本均未变化，间接依赖 `gotest.tools/v3` 已不再需要，由 tidy 移除。
7. 其余按计划完成。

### 2.3 验证结果

审查修复后（已 rebase 到 main 的 `d1eca8c`）重新执行：

| 命令 | 结果 |
|---|---|
| `make spike-gb28181`（共 5 次完整运行，最后 1 次在最终 rebase 之后；其中 1 次 `KEEP=1` 用于查看 ZLM 日志，之后手工 `docker compose down -v`） | 全部通过，约 17～18s；注册、心跳、目录（UDP 12 条分片 / TCP 1 条）、UDP / TCP 被动 / TCP 主动点播、应答 SSRC 变更（UDP、TCP 被动）、6 路并发、TCP 信令点播、SSRC 过滤均通过；未再出现 `stop media failed`；实测数据见 ADR-0022 |
| 运行后 `docker ps -a` / `docker network ls` / `docker volume ls` 按 `iot-spike-gb28181` 过滤 | 均为空，无残留 |
| `cd test && GOWORK=off go test -race -count=20 -shuffle=on ./spike/gb28181/` | 通过（单测稳定性） |
| `go test -fuzz` 对 `FuzzUnmarshalMANSCDP` 运行 30 秒、`FuzzParseSDP` 运行 15 秒 | 通过，未发现失败输入 |
| `cd test && go test -race -count=1 -tags integration ./...` | 通过（test 模块没有 integration 用例，确认编译与单测无误） |
| `make tidy` 后再次执行 | 无新增改动 |
| `make ci` | 全绿：lint（含 `spike` tag 文件、actionlint）、docs-lint（80 个 Mermaid 图）、`-race` 测试（验证包覆盖率 89.5%）、覆盖率门禁、变更行覆盖率 86.54%（基线 main）、gitleaks 无泄漏 |
| 合并前 rebase 到 main `dc7c5c6` 后：`make tools`、`make ci` | 全绿：lint、docs-lint、`-race` 测试、覆盖率门禁（pkg 96.05%）、变更行覆盖率 86.95%（基线 main）、gitleaks 无泄漏 |
| 合并前：`cd test && go test -race -count=1 -tags integration ./spike/gb28181/...`、`go vet -tags spike ./spike/...` | 通过 |
| 合并前：`make spike-gb28181` | 全部通过（约 18s），结束后清理 compose 项目 |
| `make tools` | 首次执行时 `scripts/install-git-cliff.sh` 从 GitHub Release 下载连续返回 504；改用 `gh release download` 取得同一发布包，SHA-256 与脚本固定值 `fa21e2fc…e417d0` 一致后按脚本相同方式安装到 worktree 的 `.cache/tools/bin`，未修改脚本 |

首版验证（审查修复前）另做过 1 次对照实验：测试源 GOP 临时改为 3 秒、只运行 TCP 点播用例，TCP 主动出流 357ms（改动未保留）。

### 2.4 遗留问题与后续事项

- ADR-0022 需仓库所有者评审，通过后改为「已接受」。
- sipgo 的 TCP 引用计数告警（`TCP ref went negative`）与 UDP 就绪竞态需向上游反馈；P9 压测时专项观察长连接。
- TCP 主动模式出流约 1s：日志显示是主 ZLM 等待 H264 轨道就绪，疑似模拟摄像头 `startSendRtpPassive` 的发送起点不在关键帧，稳定在 1s 左右的原因未定位；P9 用真实设备复测。
- 一次性 nonce、SSRC 全局分配都需要 Valkey，P9 实现时补集成测试；按设备配置 MANSCDP 编码属于 P9 的设备模型。
- 与本任务无关的偶发失败：最终 rebase 后的一次 `make ci` 中 `pkg/authn` 的 `TestRemoteJWKSCallerCancelDuringFetch` 失败（期望 1 次获取、实际 2 次，`-shuffle=1794131024721957650`），用同一 seed 与 `-count=30` 单独重跑均无法复现，再次 `make ci` 全绿；建议由 0010 的维护方排查该用例的时序假设。
- 未覆盖：ZLM 单端口复用收流、hook 回调（无人观看关闭、收流超时）、回放 / PTZ / 订阅 / 级联、真实设备互通，均留到 P9。
- P9 正式实现时，把本验证的无状态编解码迁入 `protocol/gb28181`（附 fuzz），sipgo 相关代码放入 `services/video`。
