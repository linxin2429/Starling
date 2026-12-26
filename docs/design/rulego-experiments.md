# RuleGo 调研实验附录

[返回调研主文档](rulego-research.md) · [改动记录 0238](../0238-rulego-research.md)

2026-12-27 在独立临时目录核对源代码、上游定向测试与进程内微基准。目的是得到可复核的执行语义和相对开销，不作为 Starling 容量报告。

## 1. 证据范围

| 样本 | 版本或提交 | 验证到哪一层 |
|---|---|---|
| [RuleGo](https://github.com/rulego/rulego/releases/tag/v1.1.0) | `v1.1.0`，`ad83cf7206caa55ef289345f9020819a726d002c` | 标签包、Go 模块、源码、定向测试、独立探针和微基准 |
| [上一标签](https://github.com/rulego/rulego/compare/v1.0.1...v1.1.0) | `v1.0.1`，`db0fdebb43f4bca9a7118b5ff3f308b0ccbd676e` | 标签间比较，另对 Go 模块内容执行递归差异检查 |
| [Server](https://github.com/rulego/rulego/tree/v1.1.0/server) | 同仓库 `server/` 独立模块 | 阅读实例、版本、存储、试跑和日志实现。核对两个 Linux amd64 发布包的校验值和构建信息，没有启动服务 |
| [规则扩展](https://github.com/rulego/rulego-components/tree/49fa2074f254441723b93a13491f772e5dc42054/stats/streamsql) | `49fa2074f254`，直接依赖 [StreamSQL v1.3.1](https://github.com/rulego/streamsql/tree/v1.3.1) 和 [RuleGo v1.0.0](https://github.com/rulego/rulego-components/blob/49fa2074f254441723b93a13491f772e5dc42054/go.mod#L23-L24) | 独立模块测试窗口、数据转换、关联、序列匹配、迟滞和锁存 |
| [IoT 扩展](https://github.com/rulego/rulego-components-iot/tree/v1.0.0/action/control) | `v1.0.0`，依赖 [RuleGo v1.0.0](https://github.com/rulego/rulego-components-iot/blob/v1.0.0/go.mod#L21) | 独立模块测试计时和失联监视。未连接工业设备 |

### 1.1 版本为何要分开记录

[Server 的 go.mod](https://github.com/rulego/rulego/blob/v1.1.0/server/go.mod) 与 [发布构建流程](https://github.com/rulego/rulego/blob/v1.1.0/.github/workflows/build.yml#L68-L86) 显示，Server 按自己的模块编译。下载 [v1.1.0 的制品和摘要](https://api.github.com/repos/rulego/rulego/releases/tags/v1.1.0)，核对压缩包 SHA-256 后仅用 `go version -m` 读取二进制元数据。

| 发布包 | 构建信息 |
|---|---|
| `rulego-server-linux-amd64.tar.gz` | Go 1.26.12，仓库修订 `ad83cf7206ca`，核心依赖 `v1.0.1` |
| `rulego-server-all-linux-amd64.tar.gz` | 核心相同，另包含 `rulego-components@49fa2074f254`、`rulego-components-iot@v1.0.0`、`streamsql@v1.3.1` 等 |

对两个上游标签的原始归档做 `diff -qr`，差异限于 `server/go.mod` 和 `server/go.sum`。独立下载的两个核心 Go 模块展开后内容一致。因而本文的核心机制可在这两个标签交叉核对。扩展测试使用扩展各自的 go.mod，尚未覆盖打包后全套模块组合，也没有对其他平台制品作推断。

### 1.2 定向测试

以下按包路径与日志中的顶层 `--- PASS: Test…` 计数。子测试、重复运行、测试代码探针、基准及没有匹配到测试的包不计入总数。

| 上游包 | 通过数 | 核对重点 |
|---|---:|---|
| `engine` | 55 | 变量绑定和重载、状态作用域、分支跳过与挂起、嵌套汇合、回调、日志分级 |
| `components/filter`、`components/common`、`components/action` | 1 + 3 + 1 | 表达式过滤、首命中和全命中、等待汇合、延迟覆盖 |
| `api/types` | 7 | 元数据并发、消息共享、解析缓存、跳数预算 |
| `rulego-components-iot/action/control` | 9 | TON、TOF、Watchdog 和配置校验 |
| `rulego-components/stats/streamsql` | 19 + 5 | 条件未命中与错误、双出口、窗口、跨消息状态、事件序列、复合键关联及缺失事件 |
| **首轮总计** | **100** | 首轮选定用例全部通过。复跑发现一项间歇失败，见下节。未运行上游全量测试 |

典型反例可直接阅读 [嵌套汇合](https://github.com/rulego/rulego/blob/v1.1.0/engine/join_branch_semantics_test.go)、[挂起后继续](https://github.com/rulego/rulego/blob/v1.1.0/engine/join_waiting_branch_test.go)、[过期延迟 ID](https://github.com/rulego/rulego/blob/v1.1.0/components/action/delay_node_test.go#L383-L449)、[缺失应答](https://github.com/rulego/rulego-components/blob/49fa2074f254441723b93a13491f772e5dc42054/stats/streamsql/stream_join_node_test.go#L200-L226)和[控制节点测试](https://github.com/rulego/rulego-components-iot/blob/v1.0.0/action/control/e2e_test.go#L190-L320)。例如缺失应答用例同时送入两条命令和一条可关联应答，只应把另一条命令判为缺失。

### 1.3 复跑发现的回调时序问题

按第 4 节重新下载源码运行时，[TestJoinCustomCollectTellsInCallback](https://github.com/rulego/rulego/blob/v1.1.0/engine/join_branch_semantics_test.go#L1590-L1633) 在循环下标 9 处报告 `endC=true endB=false`。测试同时启动两条路径，一条在自定义汇合回调里继续执行，另一条延迟 100 ms。它在 `OnMsgAndWait` 返回后立即检查[节点完成记录](https://github.com/rulego/rulego/blob/v1.1.0/engine/join_branch_semantics_test.go#L27-L49)。

在同一版本、`GOMAXPROCS=2` 下单独执行 `go test -count=30 -v -timeout=5m -run '^TestJoinCustomCollectTellsInCallback$' ./engine`。每轮处理 20 条消息，28 轮通过，2 轮各出现一次相同断言失败。包含四个独立探针的完整复跑中，100 项上游用例通过 99 项，仍只有这一项失败，脚本返回非零退出码。这是一次本地观测，不能换算为生产丢失概率。

源码存在一个能解释该现象的时间窗口。[DoOnEnd](https://github.com/rulego/rulego/blob/v1.1.0/engine/rule_context.go#L1135-L1177) 可以先异步派发分支收尾任务，再执行结束节点的 After 切面。整链的[等待通道](https://github.com/rulego/rulego/blob/v1.1.0/engine/engine.go#L1642-L1669)和[节点输出回调](https://github.com/rulego/rulego/blob/v1.1.0/engine/rule_context.go#L703-L726)由不同路径推进。下面的 `TestEndOrder` 证明两者可以分离。没有证据表明延迟分支被永久跳过或真实投递丢失。

## 2. 四个独立探针

在同一份核心库源码里创建临时测试包，四个用例均通过 `-race -count=3` 检查。没有运行租户代码，没有向外部目标投递。

| 探针 | 控制变量 | 结果和适用边界 |
|---|---|---|
| `TestProbe` | 两个条件按 `>90`、`>80` 排列，分别输入 95、65、字符串和缺字段 | `switch` 得到 A、Default、Default、Default。`inclusive` 得到 A+B、Default、Failure、Failure。两条分支结束仍只有一次全节点完成通知。结果按集合比较，不假设完成顺序 |
| `TestScope` | 连续两个 `exprFilter`，每次读状态提供器返回递增计数。第二个条件分别只看消息或判断 `snap.n == 2` | 两种情况都读两次，最终都为 True。观察到提供器按环境构建被求值，不能依赖它隐式冻结本条消息的读数 |
| `TestEndpointFlag` | 关闭 `EndpointEnabled`，注册唯一的内存计数节点，调用一次引擎 | 计数由 0 变 1。仅验证普通节点仍能执行，未测试 Server 的全部授权路径或外部接收器 |
| `TestEndOrder` | 仅保留 20 ms 延迟和结束节点。在 `OnMsgAndWait` 返回后才允许尾节点的观测回调结束，3 秒超时保护 | 单独 `-race -count=20` 均通过。同步返回可以早于观测回调结束。这个反例不需要自定义汇合节点，也不说明每次都按这个顺序执行 |

## 3. 微基准的读法

本机 Linux amd64，AMD Ryzen 7 9800X3D，Go 1.27.5。`GOMAXPROCS=1`、`nice -n 10`，每组单独启动五次测试进程，每个子基准目标计时 500 ms。机器有并行负载，以下是每次测得的平均 ns/op，主文档报告五次中位数和分配中位数。这里没有请求级 P99。

| 场景 | 第 1 次 | 第 2 次 | 第 3 次 | 第 4 次 | 第 5 次 | 中位数 |
|---|---:|---:|---:|---:|---:|---:|
| 直通 1 跳 | 3310 | 3049 | 2935 | 2727 | 2710 | 2935 |
| 直通 10 跳 | 12464 | 11580 | 10507 | 12057 | 12526 | 12057 |
| 直通 30 跳 | 33885 | 32726 | 30707 | 33158 | 31087 | 32726 |
| switch 首项 | 6913 | 6782 | 7323 | 6886 | 6560 | 6886 |
| switch 末项 | 66270 | 69216 | 66465 | 69432 | 53732 | 66465 |
| inclusive 首项 | 61625 | 73869 | 64989 | 67144 | 53568 | 64989 |
| inclusive 末项 | 72504 | 90462 | 81033 | 62158 | 54590 | 72504 |

直通组调用上游 [BenchmarkLinearChain](https://github.com/rulego/rulego/blob/v1.1.0/engine/engine_test.go#L2657-L2726) 的 `wait` 子集，节点只传递成功关系。异步提交返回时整条链可能仍在执行，因此没有将 `async` 的提交耗时并入表格。路由组用 64 个互斥的整数相等条件，每条消息恰有一个匹配，预热时校验出口。首项、末项的输入分别为 `0` 和 `63`，载荷相差一个字符。两组都排除了编译和部署成本。

按第 4 节另外两次完整跑完微基准时，同机负载不同。`switch` 首项与末项的耗时中位数分别为 9,879 与 106,065 ns/op、10,561 与 92,620 ns/op，末项约为首项的 10.74 倍和 8.77 倍。三轮分别报告，主文档引用上表首轮数据。三轮中均能看到命中位置的影响，绝对时长不宜直接用于容量规划。

这些数字支持**常见的有序条件应测量命中位置与分配量**这一判断。它们不能证明某个引擎优于其他引擎，也没有覆盖跨链候选匹配、批量拉取、数据库、网络、背压、失败重试或多租户竞争。

## 4. 复现方法

以下 Bash 命令从本仓根目录运行，使用 Go 1.27.5、Python 3、curl、tar 和 nice。临时目录建在本仓 `tmp/`，独立于 go.work。它会获取固定版本的公开源码和模块依赖，将本页第 5 节两个 Go 代码块提取到临时测试包。子进程结束即删除实验目录，Go 的正常模块和构建缓存按本机设置保留。运行前可将输出重定向到仓库 `tmp/` 下自选的日志文件。

默认执行一轮上游定向测试。预先设置 `export REPEAT_JOIN=1` 可额外单跑 30 轮第 1.3 节的用例。核心测试失败时脚本保留非零退出码，继续采集其他包和微基准的结果。各轮的失败次数和性能数字可能不同。

```bash
(
  set -euo pipefail
  root="$(git rev-parse --show-toplevel)"
  mkdir -p "$root/tmp"
  study="$(mktemp -d "$root/tmp/rulego-study.XXXXXXXX")"
  trap 'rm -rf -- "$study"' EXIT
  export GOWORK=off GOTOOLCHAIN=go1.27.5 GOMAXPROCS=2
  export TMPDIR="$study" GOTMPDIR="$study"

  fetch_rulego_source() {
    local repo="$1" revision="$2" target="$study/$1"
    mkdir -p "$target"
    curl -fsSL --retry 2 "https://codeload.github.com/rulego/$repo/tar.gz/$revision" |
      tar -xzf - --strip-components=1 -C "$target"
  }

  fetch_rulego_source rulego ad83cf7206caa55ef289345f9020819a726d002c
  fetch_rulego_source rulego-components 49fa2074f254441723b93a13491f772e5dc42054
  fetch_rulego_source rulego-components-iot v1.0.0
  cd "$study/rulego"
  go mod download
  go mod verify
  python3 - "$root/docs/design/rulego-experiments.md" <<'PY'
from pathlib import Path
import re
import sys

fence = chr(96) * 3
source = Path(sys.argv[1]).read_text(encoding="utf-8")
blocks = re.findall("^" + fence + "go\n(.*?)^" + fence + "$", source, re.M | re.S)
assert len(blocks) == 2
out = Path("researchprobe")
out.mkdir()
for name, code in zip(("probe_test.go", "route_test.go"), blocks):
    (out / name).write_text(code, encoding="utf-8")
PY

  core='TestWithVars|TestWithVarsReloadRetention|TestStrictMissingVars|TestInstanceIdNormalization|TestPoolInstancesAddressedByIdOnly'
  core+='|TestStateScopeFilter|TestStateScopeNotRegistered|TestStateScopeMissingValuesEmptyMap|TestStateScopeLiveSnapshot|TestStateScopeVarsFallback|TestStateScopeWinsOverMetadata'
  core+='|TestValidateStateScopeName|TestStateScopeRejectedAtEngineInit|TestJoin.*|TestForLoopBodyJoin.*|TestGlobalRunLog_.*|TestExprFilterNode|TestSwitchNode|TestInclusiveNode|TestDelayNode.*'
  core_status=0
  nice -n 15 go test -count=1 -v -timeout=5m -run "^($core)$" ./engine ./components/filter ./components/common ./components/action || core_status=$?
  if [[ "${REPEAT_JOIN:-0}" == 1 ]]; then
    nice -n 15 go test -count=30 -v -timeout=5m -run '^TestJoinCustomCollectTellsInCallback$' ./engine || core_status=$?
  fi
  GOMAXPROCS=1 nice -n 10 go test -count=1 -v -run '^Test(RuleMsgZeroCopyAndSharedData|JSONParsingAndCache|CacheSharedOnCopy|ConcurrentModificationSafety|MsgHopBudget|SharedDataOperations|MetadataConcurrentAccess)$' ./api/types
  nice -n 15 go test -race -count=3 -v ./researchprobe

  cd "$study/rulego-components-iot"
  nice -n 15 go test -v -count=1 -timeout=3m ./action/control
  cd "$study/rulego-components"
  nice -n 15 go test -v -count=1 -timeout=4m -run '^TestStream(TransformNode_(Hysteresis|HysteresisLowerLimit|Latch)|AggregatorNode_(StreamJoin.*|.*CEP.*|CompositeKeyJoin|InputFormatColumns|InnerJoinDropsUnmatched))$' ./stats/streamsql
  nice -n 15 go test -v -count=1 -timeout=3m -run '^TestNodeScenario_' ./stats/streamsql

  cd "$study/rulego"
  export GOMAXPROCS=1
  for i in 1 2 3 4 5; do
    nice -n 10 go test -run '^$' -bench '^BenchmarkLinearChain$/^wait$' -benchmem -benchtime=500ms -count=1 ./engine
  done
  for i in 1 2 3 4 5; do
    nice -n 10 go test -run '^$' -bench '^BenchmarkRoutes$' -benchmem -benchtime=500ms -count=1 ./researchprobe
  done
  exit "$core_status"
)
```

上述命令只复现定向测试和测量。独立核对 Server 时，可从第 1 节的发布记录下载目标平台压缩包，比对 `assets[].digest` 后解包，在临时目录执行 `go version -m <二进制文件>`，查看 `dep` 和 `vcs.revision`，无须运行程序。

## 5. 本次编写的测试代码

### 5.1 关系、外部状态、端点与回调

第 4 节脚本提取本段为 `researchprobe/probe_test.go`。探针里的 `!` 表示回调带非空错误，来源为本测试的打印约定。

```go
package researchprobe

import (
    "context"
    "fmt"
    "sort"
    "strings"
    "sync"
    "sync/atomic"
    "testing"
    "time"

    "github.com/rulego/rulego/api/types"
    "github.com/rulego/rulego/engine"
)

type state struct{ calls atomic.Int64 }

func (s *state) Get(_ context.Context, _ types.StateQuery) map[string]any {
    n := s.calls.Add(1)
    return map[string]any{"n": n}
}

// TestProbe 比较首命中与全命中在有效输入和异常输入下的出口。
func TestProbe(t *testing.T) {
    for _, node := range []string{"switch", "inclusive"} {
        for i, payload := range []string{`{"t":95}`, `{"t":65}`, `{"t":"bad"}`, `{}`} {
            chain := fmt.Sprintf(`{"ruleChain":{"id":"r"},"metadata":{"nodes":[{"id":"f","type":"%s","configuration":{"cases":[{"case":"msg.t > 90","then":"A"},{"case":"msg.t > 80","then":"B"}]}}]}}`, node)
            e, err := engine.NewRuleEngine("r", []byte(chain))
            if err != nil {
                t.Fatal(err)
            }
            var mu sync.Mutex
            var got []string
            var end atomic.Int64
            e.OnMsgAndWait(types.NewMsg(0, "telemetry", types.JSON, types.NewMetadata(), payload), types.WithOnEnd(func(_ types.RuleContext, _ types.RuleMsg, err error, rt string) {
                mu.Lock()
                defer mu.Unlock()
                if err != nil {
                    rt += "!"
                }
                got = append(got, rt)
            }), types.WithOnAllNodeCompleted(func() { end.Add(1) }))
            e.Stop(context.Background())
            sort.Strings(got)
            actual := strings.Join(got, ",")
            t.Logf("type=%s, payload=%s, branch=%s, all=%d", node, payload, actual, end.Load())
            want := map[string][]string{"switch": {"A", "Default", "Default", "Default"}, "inclusive": {"A,B", "Default", "Failure!", "Failure!"}}[node][i]
            if want != actual || end.Load() != 1 {
                t.Errorf("expected: %s & 1", want)
            }
        }
    }
}

// TestScope 统计单次执行经过两个表达式时读取宿主状态的次数。
func TestScope(t *testing.T) {
    for _, cond := range []string{"msg.t > 80", "snap.n == 2"} {
        chain := fmt.Sprintf(`{"ruleChain":{"id":"r"},"metadata":{"nodes":[{"id":"f","type":"exprFilter","configuration":{"expr":"msg.t > 70"}},{"id":"g","type":"exprFilter","configuration":{"expr":"%s"}}],"connections":[{"fromId":"f","toId":"g","type":"True"}]}}`, cond)
        p := new(state)
        cfg := engine.NewConfig(types.WithStateScope("snap", p))
        e, err := engine.NewRuleEngine("r", []byte(chain), engine.WithConfig(cfg))
        if err != nil {
            t.Fatal(err)
        }
        var got string
        e.OnMsgAndWait(types.NewMsg(0, "telemetry", types.JSON, types.NewMetadata(), `{"t":95}`), types.WithOnEnd(func(_ types.RuleContext, _ types.RuleMsg, err error, rt string) { got = rt }))
        e.Stop(context.Background())
        t.Logf("second=%s calls=%d relation=%s", cond, p.calls.Load(), got)
        if p.calls.Load() != 2 || got != "True" {
            t.Error("unexpected scope result")
        }
    }
}

// counter 仅在本进程内记录执行次数，模拟一个有副作用的动作。
type counter struct{ hits *atomic.Int64 }

func (c *counter) Type() string                                 { return "local/probe" }
func (c *counter) New() types.Node                              { return &counter{hits: c.hits} }
func (c *counter) Init(types.Config, types.Configuration) error { return nil }
func (c *counter) Destroy()                                     {}
func (c *counter) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
    c.hits.Add(1)
    ctx.TellSuccess(msg)
}

// TestEndpointFlag 核对关闭端点时调用引擎是否仍会执行普通动作。
func TestEndpointFlag(t *testing.T) {
    var hits atomic.Int64
    registry := new(engine.RuleComponentRegistry)
    if err := registry.Register(&counter{hits: &hits}); err != nil {
        t.Fatal(err)
    }
    cfg := engine.NewConfig(types.WithComponentsRegistry(registry), types.WithEndpointEnabled(false))
    chain := []byte(`{"ruleChain":{"id":"r"},"metadata":{"nodes":[{"id":"n","type":"local/probe"}]}}`)
    e, err := engine.NewRuleEngine("r", chain, engine.WithConfig(cfg))
    if err != nil {
        t.Fatal(err)
    }
    defer e.Stop(context.Background())
    e.OnMsgAndWait(types.NewMsg(0, "p", types.JSON, types.NewMetadata(), `{}`))
    t.Logf("endpoint=%t hits=%d", cfg.EndpointEnabled, hits.Load())
    if hits.Load() != 1 {
        t.Fatal("unexpected invocation count")
    }
}

// TestEndOrder 暂停结束节点的观测回调，检查同步等待能否独立返回。
func TestEndOrder(t *testing.T) {
    chain := []byte(`{"ruleChain":{"id":"r"},"metadata":{
        "nodes":[{"id":"d","type":"delay","configuration":{"delayMs":"20"}},{"id":"tail","type":"end"}],
        "connections":[{"fromId":"d","toId":"tail","type":"Success"}]}}`)
    e, err := engine.NewRuleEngine("r", chain)
    if err != nil {
        t.Fatal(err)
    }
    defer e.Stop(context.Background())
    release, observed := make(chan struct{}), make(chan bool, 1)
    e.OnMsgAndWait(types.NewMsg(0, "p", types.JSON, nil, "{}"),
        types.WithOnNodeCompleted(func(_ types.RuleContext, log types.RuleNodeRunLog) {
            if log.Id != "tail" {
                return
            }
            select {
            case <-release:
                observed <- true
            case <-time.After(3 * time.Second):
                observed <- false
            }
        }))
    close(release)
    select {
    case ok := <-observed:
        if !ok {
            t.Error("callback timed out before wait returned")
        }
    case <-time.After(3 * time.Second):
        t.Fatal("tail callback not observed")
    }
}
```

### 5.2 条件命中位置

第二个文件为 `researchprobe/route_test.go`。表达式只依赖 `t`，每轮计时前先核对出口，计时阶段不安装分支回调。

```go
package researchprobe

import (
    "context"
    "fmt"
    "strings"
    "testing"

    "github.com/rulego/rulego/api/types"
    "github.com/rulego/rulego/engine"
)

// BenchmarkRoutes 在每次只有一个分支匹配时，比较不同路由方式的代价。
func BenchmarkRoutes(b *testing.B) {
    var cases []string
    for i := 0; i < 64; i++ {
        cases = append(cases, fmt.Sprintf(`{"case":"msg.t == %d","then":"R%d"}`, i, i))
    }
    for _, kind := range []string{"switch", "inclusive"} {
        for _, value := range []int{0, 63} {
            b.Run(fmt.Sprintf("%s/%d", kind, value), func(b *testing.B) {
                dsl := fmt.Sprintf(`{"ruleChain":{"id":"r"},"metadata":{"nodes":[{"id":"n","type":"%s","configuration":{"cases":[%s]}}]}}`, kind, strings.Join(cases, ","))
                e, err := engine.NewRuleEngine("r", []byte(dsl))
                if err != nil {
                    b.Fatal(err)
                }
                b.Cleanup(func() { e.Stop(context.Background()) })
                payload := fmt.Sprintf(`{"t":%d}`, value)
                msg := func() types.RuleMsg { return types.NewMsg(0, "p", types.JSON, types.NewMetadata(), payload) }
                var route string
                e.OnMsgAndWait(msg(), types.WithOnEnd(func(_ types.RuleContext, _ types.RuleMsg, _ error, r string) { route = r }))
                if route != fmt.Sprintf("R%d", value) {
                    b.Fatal(route)
                }
                b.ResetTimer()
                for i := 0; i < b.N; i++ {
                    e.OnMsgAndWait(msg())
                }
            })
        }
    }
}
```
