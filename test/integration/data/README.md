# DA-9 读写隔离验收

按 [ADR-0046](../../../docs/adr/0046-tdengine-reader-write-risk-acceptance.md) 与 [data 设计第 17 节](../../../docs/design/data.md) 执行。以下命令都从仓库根目录运行，先将临时目录指向工作区。

```sh
export TMPDIR="$PWD/tmp/da9" GOTMPDIR="$PWD/tmp/da9"
mkdir -p "$TMPDIR"
```

## 专用 taosAdapter 与结构漂移告警

需要 Docker。测试使用独立网络、临时 TDengine 和随机生成的两个业务账号，按部署时的配置启动专用 adapter。告警测试额外启动临时 Prometheus，抓取 data-writer 注册表并按部署规则核对四类 `IotDataSchemaDrift` 告警。不会连接日常实例或投递到 Alertmanager。

```sh
go test -race -count=1 -v -tags 'integration e2e' \
  -run '^TestAdapter(Isolation|SchemaAlert)$' ./services/data/server
```

写入接口的验证同时检查服务端结果。即使 WebSocket 未及时确认修改产品表的 schemaless 请求，也必须在真实超级表中发现新增标签、新增列和列宽变化，并在指标中看到全部四类差异。独立的 [CSV 采集测试](../../../deploy/observability/otel-collector/test-reader-alert.sh) 覆盖 INSERT 和 STMT 产生的 `IotDataReaderAdapterWrite` 告警。

## Helm 渲染与网络探针

可先在 Docker 的独立回环网络中验证实际探针，确认能够区分连接成功、端口拒绝和 HTTP 故障。

```sh
go test -race -count=1 -v -tags integration \
  -run '^TestNetworkProbe$' ./test/integration/data
```

模板、测试资源和默认授权范围可单独通过 Helm 检查。此命令不会使用 kubectl 或访问集群。

```sh
go test -race -count=1 -v -tags 'integration e2e' \
  -run '^TestNetworkPolicyPlan$' ./test/integration/data
```

## 一次性测试集群

实际拦截测试需要 Helm、kubectl 和一个可丢弃的 Kubernetes 1.28 以上测试集群，CNI 必须执行 NetworkPolicy。使用受信任的独立 kubeconfig，显式指定上下文。测试不会回退使用当前上下文。测试身份须能创建、读取和删除命名空间，以及在其中创建 NetworkPolicy、创建和读取 Pod、等待 Pod 就绪并运行 `pods/exec`。集群需能获取 `busybox:1.38.0-musl`。不要指定生产或日常环境。

```sh
IOT_DA9_KUBECONFIG="$PWD/tmp/da9/kubeconfig" \
IOT_DA9_KUBE_CONTEXT=da9-test \
go test -race -count=1 -timeout=15m -v -tags 'integration e2e' \
  -run '^TestNetworkPolicy$' ./test/integration/data
```

测试在两个随机命名的命名空间中使用 Helm 渲染的完整策略，并按实际 Deployment 的 Pod 标签创建非特权探针。两端探针在 TCP 6041 返回自身名称，请求直接访问 Pod IP，避免 DNS 故障影响判定。测试按以下顺序发布策略。

| 阶段 | 验证内容 |
|---|---|
| 基线 | 所有客户端都能访问两个端点 |
| 读端入站 | 只有指定命名空间和 release 的 data-api 能访问专用实例 |
| 应用和运维 Job 出站 | 在写端尚未限制入站时，data-api 和其余无权限的常驻服务已无法访问写端 |
| 写端入站 | 只有 data-writer 与临时授权的 iotctl Job 能访问写端。命名空间、release、角色或 Job 名不正确的反例均受拦截。读端继续只允许 data-api |

只有 TCP 层明确拒绝或超时才视为拦截。kubectl 失败、HTTP 错误和返回的端点标识不匹配都会导致失败。结束时只清理本次创建且 UID 未变更的命名空间。若进程被强制中断，请销毁该一次性测试集群。

渲染成功只能说明资源配置符合预期。上线前还需确认实际集群测试通过。
