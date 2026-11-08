# 0023 P1 首个服务接入前的 pkg 补强

| 项目 | 内容 |
|---|---|
| 编号 | 0023 |
| 日期 | 2026-11-08 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [0021 P0 完成交接](0021-p0-completion-handoff.md) §3.7 B / E 类、§3.8 前置条件第 4 项；[0019 P0 总验收](0019-p0-acceptance.md) 2.5 节第 1、5 项；[0016](0016-spike-gb28181-zlm.md)（L-41 的发现记录）；[0010](0010-pkg-crypto-authn.md)（`RemoteJWKS` 的来源） |

## 一、计划

### 1.1 背景与目标

0021 §3.8 把下列三项列为 P1 首个服务（iam）接入前必须完成的前置条件：

- **L-10**：`pkg/app` 只在 `Run` 结束时调用 `otelStop`，没有对外的释放入口。服务装配代码在 `app.New` 成功之后失败（端口冲突、指标注册、gRPC 服务端创建等）时，`app.New` 创建的 OTel exporter / TracerProvider 不会关闭，反复调用 `New` 的测试会残留 exporter goroutine。
- **L-11**：distroless 镜像没有 shell / wget，容器 healthcheck 依赖二进制自带的探测子命令。目前只有 `test/obsdemo` 自带 `probe`，19 个服务会各自重复实现。
- **L-41**：`pkg/authn` 的 `TestRemoteJWKSCallerCancelDuringFetch` 偶发失败（期望拉取 1 次、实际 2 次，`-shuffle=1794131024721957650`），需要查明时序假设的根因。

目标：三项全部关闭，首批服务可以直接按 obsdemo 的方式装配，且 `make ci` 中不再有已知的偶发失败用例。

### 1.2 范围

- 做：
  - `pkg/app`：新增幂等的 `(*App).Close(ctx)`，逆序执行已注册的 `OnStop` 清理、关闭管理端口与追踪导出；`Run` 结束后再调用为无操作；`Close` 之后调用 `Run` 返回错误。
  - `test/obsdemo`：`New` 装配失败时调用 `a.Close`，回环 gRPC 连接改为创建后立即登记 `OnStop`，不再在失败分支手工关闭。
  - `pkg/app/cli`：内置 `probe` 子命令（`--url`、`--timeout`，默认探测 `http://127.0.0.1:9090/readyz`，`Spec.ProbeURL` 可改默认值），2xx 退出码为 0。
  - `test/obsdemo` 删除自带的 `probe.go`，`test/cmd/obsdemo` 改用内置版本；compose healthcheck 的命令行（`app probe --url …`）保持不变。
  - L-41：定位根因并修复（测试或实现，视根因而定），补充确定性的回归用例，用 `-race -count=200` 及多 `-cpu` 压测证明稳定。
  - 文档：`docs/ops/container-images.md`、`docs/ops/local-environment.md` 中的 healthcheck 说明；`pkg/app` 包注释中的装配示例。
- 不做：
  - L-12（`http.ServeMux` 路由模板回填）及 B 类其他事项（随对应服务落地）。
  - `probe` 的 TLS / 认证支持（管理端口只在 Pod 内回环访问，明文 HTTP 即可）。
  - Helm 模板中的探针（P5；Kubernetes 用 httpGet 探针，不需要 `probe` 子命令）。

### 1.3 方案要点

**L-10 `App.Close`**

- 资源释放（逆序 `OnStop` 清理 → 关闭管理端口 → 关闭追踪导出）抽成 `release`，由 `sync.Once` 保证只执行一次；`Run` 的收尾路径与 `Close` 共用它，因此 `Run` 之后 `Close` 为无操作，`Close` 两次也只释放一次。
- `Run` 收尾时仍逐项记录清理失败的日志并返回组件错误（行为不变）；`Close` 不记录日志，以 `errors.Join` 返回全部清理错误，由装配代码的调用方决定是否记录（只在边界记录一次）。
- 装配代码的推荐写法：

  ```go
  a, err := app.New(ctx, cfg.App)
  if err != nil { return nil, err }
  defer func() {
      if err != nil { _ = a.Close(ctx) } // 装配失败：释放 New 创建的资源与已登记的清理
  }()
  ```

**L-11 内置 `probe`**

- 从 obsdemo 平移到 `pkg/app/cli`：`cli.ProbeCommand(defaultURL)`、`cli.Probe(ctx, url, timeout)`；根命令始终注册 `probe`。
- 默认地址 `http://127.0.0.1:9090/readyz` 与 `app.DefaultConfig` 的管理端口一致；管理端口改了地址的服务可通过 `Spec.ProbeURL` 或 `--url` 指定。

**L-41 偶发失败**

- 先在本机复现（`-count=5000 -cpu=1,2,4`），再根据复现结果分析时序；根因与修复写入第二章。
- 修复不得引入 sleep；回归用例要能确定性地构造出导致失败的交错。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务服务（P1 尚未开始）；`test/obsdemo` 示例服务的装配失败路径与 `probe` 来源 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无新配置项；compose 中 obsdemo 的 healthcheck 命令保持不变；`pkg/app/cli` 的全部程序新增 `probe` 子命令 |

`pkg` 的公开 API 只新增（`App.Close`、`cli.ProbeCommand`、`cli.Probe`、`cli.DefaultProbeURL`、`Spec.ProbeURL`），`test/obsdemo` 删除 `ProbeCommand` / `Probe` / `DefaultProbeURL`（仅 obsdemo 自身使用）。

### 1.5 风险与回滚

- `Close` 与 `Run` 共用释放逻辑：若释放顺序改变可能影响现有退出流程。由现有生命周期用例与新增用例共同保证顺序不变。
- 所有 `cli` 程序都多出 `probe` 子命令：iotctl 等应用也会带上，与其现有子命令不冲突，对它们无害（可用于探测任意服务）。
- 回滚即还原本提交；三项相互独立，也可单独回退。

### 1.6 验证方式

- `pkg/app`：`Close` 的幂等、`Run` 后调用无操作、`Close` 后 `Run` 报错、清理错误聚合、追踪导出被关闭（内部用例替换 `otelStop` 计数）。
- `pkg/app/cli`：`probe` 的就绪、非 2xx、连接失败、非法地址、超时与 `Spec.ProbeURL` 用例。
- `test/obsdemo`：装配失败路径（端口冲突）后 `OnStop` 已执行；内置 `probe` 探测运行中的示例服务。
- L-41：修复前后各压测一次（`go test -race -run TestRemoteJWKS -count=5000 -cpu=1,2,4`），以及任务要求的 `-race -count=200`；原 seed `-shuffle=1794131024721957650` 整包复跑。
- `make ci` 全绿。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0023-pkg-p1-prereq.md` | 本改动记录 |
| 新增 | `pkg/app/close_internal_test.go` | `Close` 的释放顺序、幂等、错误聚合、`Run` 后无操作、`Close` 后拒绝 `Run`，以及 `Run` 收尾时的释放失败日志 |
| 新增 | `pkg/app/cli/probe.go` | 内置 `probe` 子命令：`ProbeCommand`、`Probe`、`DefaultProbeURL`、`DefaultProbeTimeout`；不跟随重定向，最多读取 64 KiB 响应体 |
| 新增 | `pkg/app/cli/probe_test.go` | 就绪、`Spec.ProbeURL`、`--url` 覆盖、非 2xx、重定向、连接失败、非法地址、超时、非法超时、位置参数、默认值与 ctx 取消 |
| 修改 | `pkg/app/app.go` | 新增 `(*App).Close(ctx)`；释放逻辑抽成 `release`（`sync.Once`），`Run` 收尾与 `Close` 共用；`Run` 在资源已释放后返回错误；包注释的装配示例加上失败时 `Close` |
| 修改 | `pkg/app/cli/cli.go` | 根命令内置 `probe`；`Spec.ProbeURL`；包注释 |
| 修改 | `pkg/authn/jwks.go` | L-41 修复：`PublicKey` 改用 `refreshIfDue`，在 singleflight 的拉取函数内复查 `nextFetch`，未到期时直接返回最近一次拉取的结果（新增 `lastErr`）；显式 `Refresh` 仍不受限 |
| 修改 | `pkg/authn/jwks_test.go` | 新增确定性回归用例 `TestRemoteJWKSRefreshIfDueRechecksAfterSnapshot`；`TestRemoteJWKSCallerCancelDuringFetch` 注释说明三种交错 |
| 修改 | `test/obsdemo/server.go` | `New` 装配失败时关闭已监听端口并调用 `a.Close`（释放失败以 `errors.Join` 追加到装配错误之后）；回环 gRPC 连接创建后立即登记 `OnStop` |
| 修改 | `test/obsdemo/obsdemo_test.go` | `TestProbe` 改用 `cli.ProbeCommand`；端口冲突用例新增「装配失败后已监听的端口被释放」 |
| 修改 | `test/cmd/obsdemo/main.go` | 去掉自带的 `probe` 子命令，改用内置版本 |
| 修改 | `test/go.mod` | `make tidy`：`test` 模块不再直接引用 cobra，改为间接依赖 |
| 修改 | `deploy/compose/docker-compose.yaml` | 只改 obsdemo healthcheck 的注释，命令行不变 |
| 修改 | `docs/ops/container-images.md` | 第 2 节新增「健康检查（`probe` 子命令）」：参数、退出码、compose 写法，Kubernetes 用 `httpGet` |
| 修改 | `docs/ops/local-environment.md` | demo profile 约定中的 healthcheck 说明改为内置 `probe` |
| 修改 | `docs/standards/layering.md` | LAY-32 补充装配失败时调用 `Close`；装配示意中 `Register` 失败时 `errors.Join(err, a.Close(ctx))`；入口子命令列表加上 `probe` |
| 修改 | `docs/standards/configuration.md` | 入口子命令列表加上内置 `probe` |
| 修改 | `CHANGELOG.md` | 追加条目 |
| 删除 | `test/obsdemo/probe.go` | 已沉淀到 `pkg/app/cli` |

**L-41 根因**

`RemoteJWKS.PublicKey` 先在读锁下读取缓存快照（`fetchedAt`、`nextFetch`），据此决定是否调用 `Refresh`；`Refresh` 进入 `singleflight.DoChan`。两步之间不持锁。用例中 `close(release)` 之后，后台拉取的收尾（`complete` 写入缓存 → singleflight 移除键）与主 goroutine 的第二次 `PublicKey` 并发进行，有三种交错：

1. 主 goroutine 进入 `DoChan` 时拉取仍在进行 → 合并，拉取 1 次；
2. 主 goroutine 读快照时 `complete` 已完成 → 缓存新鲜，不拉取，共 1 次；
3. **主 goroutine 读到旧快照（`complete` 之前），而进入 `DoChan` 时 singleflight 已移除键** → 发起第二次拉取，共 2 次。

用例假设只有前两种交错，第 3 种窗口极窄（需要后台 goroutine 恰好在主 goroutine 的 `RUnlock` 与 `DoChan` 之间完成收尾），因此同 seed `-count=30` 无法复现。这不只是测试的时序假设问题：在生产中它表现为按旧快照突破 `MinRefreshInterval`（或失败退避）的重复拉取，违背 `RemoteJWKS` 文档承诺的「成功拉取后至少间隔 MinRefreshInterval 才再次拉取」，所以修实现而不是放宽用例。

```mermaid
sequenceDiagram
  participant M as 主 goroutine（PublicKey）
  participant C as RemoteJWKS 缓存（mu）
  participant S as singleflight
  participant B as 后台拉取（拉取函数）
  B->>B: fetch 返回（release 已关闭）
  M->>C: RLock 读快照：fetchedAt 为零，需要拉取
  B->>C: complete：写入公钥，nextFetch = now + MinRefreshInterval
  B->>S: 拉取函数返回，移除键 refresh
  M->>S: DoChan(refresh)：无进行中的调用
  alt 修复前
    S->>B: 再次执行拉取函数，第 2 次请求
  else 修复后（refreshIfDue）
    S->>C: 拉取函数内复查 nextFetch：未到期
    S-->>M: 直接返回最近一次拉取的结果，不发请求
  end
```

修复的正确性依赖一个顺序：`complete` 在拉取函数内执行，先于 singleflight 移除键；因此任何「新发起」的拉取函数都能看到刚完成的结果。显式 `Refresh`（启动预热）语义不变，仍立即拉取。

### 2.2 与计划的偏差

- 计划只写了更新 ops 文档；实施时发现 `docs/standards/layering.md` 的装配示意与 `configuration.md` 的子命令列表也需要同步，一并修改。
- `Close` 除了计划中的追踪导出，还逐项执行已登记的 `OnStop` 清理并关闭管理端口（与 `Run` 收尾共用同一段逻辑），这样装配代码只需要「资源创建后立即登记」，失败时一次 `Close` 即可；obsdemo 的回环 gRPC 连接据此改为创建后立即登记。
- `probe` 比 obsdemo 原实现多了两点：不跟随重定向（健康检查只认目标端点的状态码）、`--timeout` 非正数时报错。

### 2.3 验证结果

- **L-41 修复前复现**（`pkg` 模块，`TMPDIR=./tmp/gotest`）：
  - `go test -race -run TestRemoteJWKSCallerCancelDuringFetch -count=3000 ./authn/`：通过，未复现；
  - `go test -race -run TestRemoteJWKSCallerCancelDuringFetch -count=5000 -cpu=1,2,4 ./authn/`：15000 次中 **2 次失败**（`expected: 1, actual: 2`），与 0016 的现象一致；
  - `go test -race -shuffle=1794131024721957650 -count=50 ./authn/`：通过（窗口与 seed 无关，只与调度有关）。
- **回归用例有效性**：临时把 `refreshIfDue` 改回不复查（等价于修复前的 `Refresh`），`TestRemoteJWKSRefreshIfDueRechecksAfterSnapshot` 两个子用例均失败（`expected: 1, actual: 2`）；恢复后通过。
- **L-41 修复后**：
  - `go test -race -run TestRemoteJWKSCallerCancelDuringFetch -count=5000 -cpu=1,2,4 ./authn/`：15000 次全部通过；
  - `go test -race -shuffle=on -count=200 ./authn/`（整包）：通过；
  - `go test -race -shuffle=1794131024721957650 -count=50 ./authn/`：通过；
  - `go test -race -run TestRemoteJWKS -count=20000 -cpu=1,2,4 ./authn/`（全部 6 个 `RemoteJWKS` 用例，各 60000 次）：通过，耗时 120s。
- `go test -race -count=5 ./app/...`（`pkg`）与 `go test -race -count=2 ./obsdemo/ ./cmd/obsdemo/`（`test`）：通过。
- `make tidy`：`test/go.mod` 中 cobra 由直接依赖改为间接依赖（首次 `make ci` 的 `lint-tidy` 拦截后修正）。
- `make ci`：全绿。golangci-lint 7 个模块零告警，buf / errcodes / archcheck / actionlint / lint-tidy 通过；docs-lint 校验 142 个 Mermaid 图通过；`-race -shuffle` 单测全部通过；`pkg` 覆盖率 96.14%；变更行覆盖率 95.65%（88/92，基线 main；未覆盖的是 `pkg/app` 关闭管理端口失败分支与 obsdemo 中 `Close` 本身失败时的错误拼接）；gitleaks 无泄漏。

### 2.4 遗留问题与后续事项

- L-12 等 B 类其他事项仍按 0021 §3.7 的落地阶段处理。
- 首批服务（iam 起）的装配代码按 LAY-32 与 `docs/standards/layering.md` 的示意在失败时调用 `a.Close`；compose 中的新服务 healthcheck 直接使用 `["CMD", "/usr/local/bin/app", "probe"]`。
- 凡以 `cli.Spec` 为入口的程序都会带上 `probe` 子命令（iotctl 自建命令树，不受影响）；对不提供管理端口的程序无实际用途，但也无副作用。
