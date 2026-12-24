# Starling 身份、模型与 MQTT 数据面

本 Chart 部署 [P1、P2](../../../docs/architecture/platform-design.md#10-分阶段实施) 的十二个服务。默认有十四个常驻工作负载、七个迁移 Job。本地全栈仍用 Compose。数据库、消息系统、网格、控制器由集群提供，全量依赖和生产 HA 演练在 P5 交付。

| 工作负载 | 内部端口 | 依赖及专用配置 |
|---|---|---|
| iam | gRPC 9000、JWKS 8080 | 独立的应用池、DEK 池与分区维护直连池，Valkey、Transit，JWT、刷新令牌与内部公钥策略 |
| product | gRPC 9000 | PgBouncer、Transit、iam、device 和各 script 池 |
| device | gRPC 9000 | PgBouncer、Transit、S3、iam、product。将 `oss.access_key` 设为授权的访问标识，`oss.secret_key` 由凭据卷提供 |
| pki | gRPC 9000 | PgBouncer、Transit、iam、device。先用隔离作业导入 CA 密封包，签发进程不挂载根私钥或导入凭据 |
| apigw | HTTP 8080 | Valkey、iam 的 JWKS 和八个 gRPC 后端。data 只指向 data-api |
| connector | gRPC 9000 | Valkey、iam、product、device、pki。另有四层设备入口和单独的 TLS 卷 |
| scheduler | gRPC 9000 | PgBouncer、Valkey，只受理 processor 与 command 的内部调用 |
| processor | gRPC 9000 | Valkey、product、scheduler 和各 script 池 |
| command | gRPC 9000 | PgBouncer、分区维护直连池、Valkey、iam、device、product、scheduler 和各 script 池 |
| data-writer | 仅管理端口 | PgBouncer、Valkey、写入用 taosAdapter、iam、product |
| data-api | gRPC 9000 | PgBouncer、Valkey、专用 taosAdapter、iam、product、device |
| script-p0、script-p1 | gRPC 9000 | 每池独立副本，调用 product 读取脚本源码 |
| push | HTTP 8080 | iam、device 和 iam 的 JWKS，承载 WebSocket 与 SSE |

常驻服务都访问 OTel Collector，除 script 外还访问 NATS。管理端口 9090 提供探针与指标，网络策略只允许 Prometheus 抓取。内部 Service 类型为 ClusterIP，脚本池使用无头 Service，gRPC 客户端从 DNS 解析到各就绪副本。ServiceMonitor 保留告警依赖的 `job`、`service` 短名。两个 data 单元分别使用工作负载名，所有脚本池共用 `script`，按指标的 `pool` 标签区分。

## 1. 准备依赖

1. 准备专用命名空间和默认拒绝策略，启用服务网格 mTLS 与 NetworkPolicy。需有 Metrics Server、Prometheus Operator、KEDA 和 External Secrets Operator，支持 `monitoring.coreos.com/v1` 的 ServiceMonitor（含 `scrapeProtocols`）、`keda.sh/v1alpha1` 的 ScaledObject 和 `external-secrets.io/v1` 的 ExternalSecret。按 [SEC-100 至 SEC-102](../../../docs/standards/security.md) 核对镜像与网络。
2. 按 [iotctl 手册](../../../docs/ops/iotctl.md) 准备数据库、角色、授权、JetStream 流和租约桶。为各服务建立独立的 NATS、Valkey、Transit 等账号及最小授权，准备 S3 桶和受限身份。告警、看板与 SLO 见 [observability](../../observability)。
3. 复制 [values.yaml](values.yaml) 到受控配置目录。按实际 Pod 的命名空间、标签、监听端口修改 `peers`。DNS 选择 `k8s-app`，其余依赖使用 `app.kubernetes.io/name`。校验 CNI、网格数据面和依赖端的入站规则。使用外部托管地址、NodeLocal DNS 或额外控制面连接时按需增加精确规则。
4. 指定 `image.repository` 与 `image.tag`。`environment` 取 `staging` 或 `prod`。生产为每个服务设置 `image.digests.<服务>` 为真实 `sha256` 摘要，并单独配置 `externalSecrets.prefix`。HPA 或 KEDA 持有副本数，PDB 限制自愿中断，资源规格需按生产压测校准。
5. 应用 release 名用小写字母开头，最多 40 个字符。下文以 `p1` 为例。应用和迁移访问层使用不同 release，部署在同一命名空间。数据库管理员在每组 taosAdapter 所在命名空间分别发布读端和写端的入站策略。

### 1.1 设备与北向入口

- `p1-mqtt` 为 LoadBalancer，`externalTrafficPolicy: Local` 保留源 IP，默认只开放 8883（TLS）与 8084（WSS），TLS 在 connector 终止。启用 `connector.plaintextTCP` 或 `connector.plaintextWS` 分别开放 1883 或 8083，同步变更监听与网络规则。明文有口令重放风险。若负载均衡器使用 PROXY protocol，配置 `mqtt.proxy_protocol.mode=require` 并限定可信来源网段。
- `p1-api` 的两个路径共用 HTTPS 域名与证书。默认采用 [F5 NGINX Ingress Controller 的注解](https://docs.nginx.com/nginx-ingress-controller/configuration/ingress-resources/advanced-configuration-with-annotations/)，设置 `ingress.className`、`host`、`tlsSecretName` 及 `peers.gateway`。核对入口确实保留 `X-Forwarded-For`、禁用响应缓冲与上游重试、支持 WebSocket 升级。超时默认 90 秒，须覆盖三倍心跳间隔。优先将 `/api/v1/realtime/` 交给 push，其余 `/api/` 交给 apigw。外部自管入口时设 `ingress.enabled=false`，保留网关来源的精确网络规则。
- 首次发布先设 `ingress.realtime=false`。核对 push 的 CORS 允许来源与 `http_edge.trusted_proxies`，生产指定明确的合法来源与受信代理网段，禁止通配和携带 Cookie。push 就绪后启用实时路由，关闭时恢复该开关。

### 1.2 扩缩与容量

| 工作负载 | 默认副本数 | 触发指标 |
|---|---|---|
| connector | 4～5 | CPU 70% 或每 Pod 25000 个连接 |
| script 每池 | 2～6 | CPU 60% |
| data-api | 2～4 | CPU 70% |
| processor | 2～4 | `processor-uplink` 积压 |
| data-writer | 2～4 | `data-writer-tdengine` 和 `data-writer-latest` 积压 |
| command | 2～4 | `command-reply`、`command-status`、`command-timer` 积压 |
| 其余服务 | 2～6 | CPU 70% |

- 为 connector 预留跨主机反亲和所需的节点数。通过 `custom.metrics.k8s.io` 按 Pod 暴露 `iot_connector_connections`。若使用独立优先级，预置 PriorityClass 再指定 `dataPlanePriorityClass`，只对 connector、processor 生效。
- 按 [KEDA 的 JetStream 扩缩器](https://keda.sh/docs/2.21/scalers/nats-jetstream/) 配置 `keda.monitoringEndpoint`、`account`、`useHttps`。监控端口只向受控组件开放。部署方填写真实账号，核对能在监控端查到指定流与 durable。分区流每个消费者对应八个触发器，分别匹配 `UPLINK_0` 至 `UPLINK_7` 或 `EVENTS_0` 至 `EVENTS_7`。计时器使用单个 `TIMERS` 触发器。扩容取最大需求，KEDA 独占这三个工作负载的扩缩控制。
- `workloadResources`、`goMemoryLimit`、`workloadScaling`、`keda.lagThreshold` 是按设计预算选的起始值，压测后校准。扩大消费者规模前按[数据面契约](../../../docs/design/data-plane.md)重新核算 MaxAckPending。三种 KEDA 工作负载与 connector 滚动更新时最多一副本不可用，额外副本为零。connector 退出宽限期至少 180 秒，其余 60 秒，均应覆盖实际摘流及停止时限。

## 2. 配置与凭据

由部署方提供只含非敏感配置的 ConfigMap，挂载为 `/etc/iot/<服务>.yaml`。参照[配置文件](../../../configs/)的字段与[测试样例](../../../test/helm/fixtures_test.go)的环境差异，替换所有本机地址、示例值与开发签名材料。

| 对象 | ConfigMap 名 | 配置键 | 远端属性集合 |
|---|---|---|---|
| 常驻 | `p1-<工作负载>-config` | `<服务>.yaml` | `<prefix>/<工作负载>/serve` |
| 迁移 | `p1-<服务>-migrate-config` | `<服务>.yaml` | `<prefix>/<服务>/migrate` |

例如 `p1-data-writer-config` 与 `p1-data-api-config` 各提供 `data.yaml`，`p1-script-p0-config` 与 `p1-script-p1-config` 各提供 `script.yaml`。Chart 对应注入 `IOT_DATA_UNITS` 或 `IOT_SCRIPT_POOL__NAME`。服务间 gRPC 地址和 JWKS 地址按应用 release 生成，依赖地址由外置配置提供，须与 `peers` 选择的 Pod 一致。

- [ExternalSecret](https://external-secrets.io/latest/api/externalsecret/) 通过命名空间内的 `SecretStore` 逐项同步。远端属性名等于挂载文件名，例如 `DB__PASSWORD`。模板映射为 `IOT_<服务>_DB__PASSWORD_FILE`。使用只读卷、`defaultMode: 0400` 和非 root 身份 65532。按 [Kubernetes 卷权限说明](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/) 核查 `fsGroup` 对实际属组和权限的影响。
- 迁移只需 `APP__DEV_SECRET_SHA256` 与 `MIGRATE__PASSWORD`。配置包含 `app`、`migrate`。iam 另需 `audit.retention` 和 `login_log.retention`，command 另需 `retention`，均与常驻服务一致。迁移直连主库，角色独立。iam 与 command 分区维护器通过专用连接执行 DDL，运行期的迁移口令只对这两个服务同步。
- 签发方持有私钥，验签方挂载对应公钥。将 `keyIDs` 与 `principal_token.keys`、`service_token.active` 及 IAM 的 `jwt.active`、`refresh.active` 对齐。按[开发材料策略](../../../docs/ops/development-secret-policy.md)挂载禁止清单。私钥、口令、Transit 令牌和明文清单都不写入 values、ConfigMap 或命令行。
- iam、product、device、pki 使用 `kms.provider=transit` 和 HTTPS 地址。生产要求 IAM 的 `platform.require_login_allowlist=true`、网关的 `state_store.durable_replicas>=1` 并关闭公开 API 调试入口。网关与后端使用本次 release 的 DNS 名，例如 `dns:///p1-iam:9000`。按[配置规范](../../../docs/standards/configuration.md)核对连接、TLS、令牌受众及可信代理。
- connector 通过 `nats_signing.account` 指定账号公钥，只挂载受限签名种子 `NATS_SIGNING__SEED`，不挂载普通 NATS 口令。Valkey 必须启用 AOF 并支持 `WAITAOF`，生产至少等待一个副本。用预置 Secret `connector.tlsSecretName` 提供 `tls.crt`、`tls.key`，用 ConfigMap `connector.policyConfigMapName` 提供设备信任链 `ca.crt` 和黑名单 `blocklist.yaml`（`cidrs`、`client_ids`）。整卷挂载，更新时核对 `iot_connector_config_reloads_total`。
- 三个脚本调用方的 ConfigMap 省略 `script.pools`、`script.dedicated` 和 `script.draining_pools`，避免 map 合并时保留已移除的池。Chart 统一注入目标、单次尝试和 2 秒超时。专属表键为小写带连字符的租户 UUID，值为活跃池名。至少保留一个共享池。脚本进程没有 NATS、数据库、缓存和 KMS 凭据。
- 下列只读命令列出所需的属性名，不读取远端值。`values` 指已审阅的非敏感部署参数文件。

```bash
helm template p1 deploy/helm/starling -f "$values" --show-only templates/external-secrets.yaml
helm template p1-access deploy/helm/starling -f "$values" --set-string migrationAccessFor=p1
```

### 2.1 数据读写隔离

两个 data 工作负载使用同一服务签名身份和不同的运行凭据。NATS、Valkey 用户名分别为 `data-api`、`data-writer`。写端通过 `peers.tdengineWriter` 以 `iot_writer` 连接。读端通过 `peers.tdengineReader` 以 `iot_reader` 连接。两组各配置至少两个独立 DNS 端点，后端选择器不得重叠，口令独立注入并定期轮换。只有 data-api 取得平台查询凭据、分页密钥及 apigw 公钥。

[ADR-0046](../../../docs/adr/0046-tdengine-reader-write-risk-acceptance.md) 记载了开源版无法强制只读的风险。生产放行前须验证全部补偿措施，包含以下检查。

1. 读端实例禁用所有协议插件，SQL 规则只允许 `SELECT`。按 [TD-54](../../../docs/standards/database-tdengine.md) 核对实际 CNI 和网格行为。只有目标 release 的 data-api 能访问读端，且它无法访问写端。写端仅放行该 release 的 data-writer 与临时批准的 iotctl Job。核查其他 NetworkPolicy 没有额外授权，并限制创建带这些标签的 Pod 的权限。
2. 开启专用实例 SQL、STMT 日志，采集组件只读挂载 `/var/log/tdengine-reader/`，确认日志进 Loki、计数从 Collector 暴露且 `IotDataReaderAdapterWrite` 能告警。数据库健康通过 taosKeeper 采集，勿向通用抓取器开放专用实例。
3. 验证 schema 管理器的结构核对和告警。无结构变化的部分 schemaless 写入无法检测。升级 TDengine 或 taosAdapter 时重做 ADR 的测试矩阵。

## 3. 首次部署和升级顺序

[Helm 的 pre-install 钩子](https://helm.sh/docs/topics/charts_hooks/) 先于普通资源执行。迁移 Secret 与 NetworkPolicy 由独立的访问层 release 提供，避免首次启动等待同一 release 尚未创建的资源。迁移访问层默认生成七份迁移 ExternalSecret 和七份 NetworkPolicy。读端、写端访问层各生成一份入站 NetworkPolicy。

```mermaid
flowchart TD
  P["准备集群、外置配置与依赖"] --> T["在数据库命名空间安装读端、写端访问策略"]
  T --> A["安装或更新迁移访问层"]
  A --> S{"七份迁移凭据已同步"}
  S -->|否| H["停止发布，核对凭据、授权与依赖"]
  S -->|是| I{"全新库"}
  I -->|是| M["初始化 TDengine 账号，预执行 PG 迁移后引导 IAM、导入 PKI"]
  M --> B{"首次安装应用"}
  I -->|否| B
  B -->|是| W["安装写端、调度与接入依赖，预先执行七个迁移 Job"]
  W --> C{"固定超级表、各分区消费者与调度分片已就绪"}
  C -->|否| H
  C -->|是| R["升级为完整应用，先执行七个迁移 Job"]
  B -->|否| R
  R --> D["确认各工作负载就绪，核对监控和读写隔离后开放流量"]
```

仅在授权集群执行部署命令。`ns` 是应用命名空间，`readns` 和 `writens` 分别是 `peers.tdengineReader.namespace` 和 `peers.tdengineWriter.namespace`。首次发布前保留入口侧的流量限制，在各服务与权限核对通过后解除。

```bash
helm upgrade --install p1-reader deploy/helm/starling -n "$readns" -f "$values" \
  --set-string readerAccessFor=p1 --set-string readerClientNamespace="$ns" --wait
helm upgrade --install p1-writer deploy/helm/starling -n "$writens" -f "$values" \
  --set-string writerAccessFor=p1 --set-string writerClientNamespace="$ns" --wait
helm upgrade --install p1-access deploy/helm/starling -n "$ns" -f "$values" \
  --set-string migrationAccessFor=p1 --wait
for svc in iam product device pki scheduler command data; do
  kubectl -n "$ns" wait --for=condition=Ready --timeout=180s "externalsecret/p1-$svc-migrate"
done
```

按 [TDengine 账号手册](../../../docs/ops/tdengine-accounts.md) 初始化或核对账号。部署方为 `iotctl tdengine accounts` 准备单独的短期 Job，应用 Chart 不持有 root 凭据。

1. 为本次 Job 指定唯一名称 `job`，在 `ns` 中运行。其 Pod 模板设置 `app.kubernetes.io/name=iotctl` 和 `app.kubernetes.io/instance=p1`。核对集群的 Job 控制器会设置 `batch.kubernetes.io/job-name` 标签。
2. 仅在上述 `p1-writer` 与 `p1-access` 两条命令末尾各追加 `--set-string writerJobName="$job"`，更新两层授权。前者临时允许该 Job 访问写端。后者增加该 Job 的出站策略，只允许 DNS 与写端。确认规则生效后再创建作业。禁止使用读端进行初始化。
3. 核对执行结果，删除作业并撤销短期凭据。用原命令重发两层授权，验证临时许可已移除。若要在非生产环境执行 `simulator verify`，按 TD-54 单独限制到读端，验收后撤销。

首次空库在发布服务前用以下命令检查迁移清单。将七个迁移作业交由受控引导流程执行并确认完成。应用发布时幂等重复执行 `migrate up`。

```bash
helm template p1 deploy/helm/starling -n "$ns" -f "$values" --show-only templates/migrate.yaml
```

空库迁移完成后，在应用发布前分别运行两个一次性引导作业。此时只有迁移访问层就绪，应用的 Secret 和 NetworkPolicy 尚未创建。为每个作业预先准备专用 ConfigMap、短期凭据卷和网络授权，确认同步完成后再启动。只放行各自的 DNS、数据库和 Transit 等必要连接，核对网格策略。以下命令展示镜像内的参数，`admin_cidrs` 由值班人根据管理员的实际可信出口确定。

```bash
/usr/local/bin/app --config /etc/iot/iam.yaml bootstrap \
  --admin-password-file /run/bootstrap/admin-password \
  --platform-login-cidrs "$admin_cidrs"
```

- IAM 作业通过 [LoadConfig](../../../services/iam/conf/conf.go) 校验完整配置。按第 2 节准备独立的 IAM 运行配置和相应的 `*_FILE` 映射，包括应用池、DEK 池、令牌与其他校验必需的材料。作业不开迁移池，移除 `MIGRATE__PASSWORD` 及其映射。首次创建必需管理员口令文件，生产还必需非空登录白名单。核对创建结果后立即销毁临时口令文件，首次登录按提示改密。

```bash
/usr/local/bin/app --config /etc/iot/pki.yaml import-ca --dir /run/import/ca
```

- [PKI 密封包导入](../../../docs/design/pki.md#14-发布与回滚)使用独立的 `app`、`db_import` 与 `kms` 配置，准备禁止清单、受限 `pki_importer` 口令和 Transit 令牌。只读挂载密封包，核对 CA 指纹。不要挂载根私钥。确认两项引导都成功后撤销临时授权，移除引导作业、临时卷与网络规则。

首次安装应用前，确认访问层、全部外置配置与凭据就绪。按 [data 首次上线顺序](../../../docs/design/data.md#18-发布与回滚) 先部署 data-writer 和它所需的 iam、product、device 及脚本池。同时准备 [scheduler](../../../docs/design/scheduler.md#18-发布与回滚) 和接入所需的 pki。此阶段没有 MQTT 或北向入口，也没有 processor 和 command。EVENTS 采用 Interest 保留策略，匹配的消费者建立之前发布的消息会丢失。写端的 schema 与指令日志由不同的 leader 管理，必须分别核验。

```bash
helm install p1 deploy/helm/starling -n "$ns" -f "$values" \
  --set writerBootstrap=true --wait --timeout 25m
kubectl -n "$ns" rollout status deployment/p1-data-writer --timeout=300s
```

在调度看板确认 16 个分片都有持有者。在目标 TDengine 核对 schema 管理器已创建全部固定超级表。使用有查询权的 NATS 上下文检查 EVENTS 的八个分区，逐个确认以下三个 durable 的名称与过滤条件。任一检查失败都应停止发布并检查选主、授权与依赖。以后增加 EVENTS 消费者时也须先建立 durable 再启用发布方。

```bash
for p in 0 1 2 3 4 5 6 7; do
  for name in data-writer-tdengine data-writer-latest data-writer-cmdlog; do
    nats consumer info "EVENTS_$p" "$name" || exit 1
  done
done
```

通过以上检查和第 2 节的专用读端验证后，升级为完整应用。后续升级也用下列命令。`writerBootstrap` 只用于新安装，禁止升级时启用或通过回滚恢复到引导版本。已有 P1 应用升级时，先阻止设备上行、指令创建等新流量，确认没有待处理的上行或指令，再升级并按上述步骤核对超级表与消费者，最后放行。更新外置配置或轮换密钥后递增 `configRevision`，确认凭据同步版本并重启对应 Pod。密钥轮换按服务手册保留验签重叠窗口。

```bash
helm upgrade p1 deploy/helm/starling -n "$ns" -f "$values" \
  --set writerBootstrap=false --wait --timeout 25m
nats consumer info TIMERS processor-timer
nats consumer info TIMERS command-timer
```

- 确认两个定时器消费者、processor 的八个 UPLINK 消费者以及 command 的应答和状态消费者就绪，核对 connector 与北向服务的健康检查，再放行流量。
- 分阶段升级时，先设置 `image.canary.data-writer` 为新摘要。迁移 Job 先用新写端镜像执行兼容旧读端的扩展，再滚动写端。写端稳定后更新 `image.digests.data` 并移除该覆盖，滚动读端。脚本池先用 `image.canary.script-p1` 更新 p1，观察失败率、时延和子进程退出 30 分钟后更新 `image.digests.script` 并移除覆盖。
- 增加脚本池时先加入 `script.standbyPools` 并验证就绪，创建重试 durable 与授权后移入 `script.pools`。移除时先从活跃池移入 `script.drainingPools`，processor 继续处理积压。清空后转为待命，移除 durable 与授权，最后从待命列表删除。三个列表须互斥，更新时同步修订专属表。

失败时保存迁移输出和告警，检查事件、角色、网络与凭据。失败的钩子 Job 最多保留一天，下次同名钩子会替换旧作业。保留访问层和外置数据，服务仅回滚到兼容版本，数据库按 [PG-50](../../../docs/standards/database-postgresql.md) 只前滚。不得回退吊销状态。

## 4. 本地验证

使用 Helm 4.3.3、Docker Compose v2 和仓库 Go 工具链运行 `make lint-helm`。此目标检查三个访问层和应用模板，通过 Go 加载器读取渲染的临时凭据，核对监听端口、依赖地址、退出时限、镜像、选择器、探针、资源、权限与迁移钩子。检查同时离线展开 Compose 示例，核对迁移和 IAM 一次性作业的凭据范围。密钥由测试随机生成。检查不会安装 Chart、启动容器或联系集群。

## 5. 轮换 IAM 用户令牌和刷新密钥

`keyIDs.jwt` 与 `keyIDs.refresh` 分别对应外置 `iam.yaml` 的 `jwt.active` 和 `refresh.active`。`additionalKeyIDs` 只为 IAM 服务挂载重叠期所需的其他密钥，两个列表默认为空。所有 kid 在 `keyIDs` 和两个列表中均须唯一，使用小写字母开头的字母数字串，最多 32 个字符。Chart 不修改外置配置，也不会自动切换签发密钥。

下表以应用 release `p1` 为例。两类密钥可以独立轮换，每个阶段递增 `configRevision`，按第 3 节更新应用，检查 `p1-iam` 的 ExternalSecret 已同步且所有 IAM 副本均已就绪。

| 阶段 | `keyIDs.jwt` | `additionalKeyIDs.jwt` | `keyIDs.refresh` | `additionalKeyIDs.refresh` |
|---|---|---|---|---|
| 预发布新密钥 | `iam1` | `[iam2]` | `refresh1` | `[refresh2]` |
| 切换 active | `iam2` | `[iam1]` | `refresh2` | `[refresh1]` |
| 各自的重叠期结束 | `iam2` | `[]` | `refresh2` | `[]` |

1. 在 `<prefix>/iam/serve` 添加 `JWT__KEYS__IAM2__PRIVATE_KEY` 或 `REFRESH__KEYS__REFRESH2__KEY`，保留旧属性。将新 kid 加到对应列表，保持原 active。切换 JWT 前，确认 JWKS 已同时发布两把公钥且网关与 push 已刷新。
2. 在外置配置中修改对应的 active，同步将新 kid 移入 `keyIDs`、旧 kid 移入 `additionalKeyIDs`。如需回滚到旧 active，保留两套材料。
3. 按 [IAM 轮换手册](../../../docs/ops/runbooks/iam/key-rotation.md)分别计算退役时间。JWT 旧密钥保留至最后一个旧访问令牌过期并经过时钟偏差宽限期，刷新密钥保留至旧会话绝对超时。先从对应列表移除旧 kid，待发布完成再按手册清理远端旧材料。
