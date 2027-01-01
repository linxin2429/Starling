# Starling 身份、接入、规则与分析应用

本 Chart 部署 [P1～P3](../../../docs/architecture/platform-design.md#10-分阶段实施) 的十五个服务和 P4 的 IAM 出站单元。默认转发组对应 21 个常驻工作负载、10 个迁移 Job 与 4 个分区维护 CronJob。每增加一个转发组就增加一个隔离的 sink 工作负载。本地全栈仍用 Compose。数据库、消息系统、网格、控制器由集群提供，全量依赖和生产 HA 演练在 P5 交付。

| 工作负载 | 内部端口 | 依赖及专用配置 |
|---|---|---|
| iam | gRPC 9000、JWKS 8080 | 独立的应用池、DEK 池与分区维护直连池，Valkey、Transit，JWT、刷新令牌与内部公钥策略 |
| iam-egress | gRPC 9000 | 与 iam 共用镜像，只接受 iam 的专用 SERVICE 令牌。网络仅放行 DNS、OTel 和明确指定的身份源 |
| product | gRPC 9000 | PgBouncer、Transit、iam、device 和产品脚本池 |
| device | gRPC 9000 | PgBouncer、Transit、Valkey、S3、iam、product。配置 `cache.addrs` 与 `device` 账号，`CACHE__PASSWORD` 由凭据卷提供。将 `oss.access_key` 设为授权的访问标识，`oss.secret_key` 由凭据卷提供 |
| pki | gRPC 9000 | PgBouncer、Transit、iam、device。先用隔离作业导入 CA 密封包，签发进程不挂载根私钥或导入凭据 |
| apigw | HTTP 8080 | Valkey、iam 的 JWKS 和十一个 gRPC 后端。data、rule、notify 分别只指向 data-api、rule-eval、notify-api |
| connector | gRPC 9000 | Valkey、iam、product、device、pki。另有四层设备入口和单独的 TLS 卷 |
| scheduler | gRPC 9000 | PgBouncer、Valkey，受理 processor、command、rule、alarm 与 data 的内部调用 |
| processor | gRPC 9000 | Valkey、product、scheduler 和产品脚本池 |
| command | gRPC 9000 | PgBouncer、分区维护直连池、Valkey、iam、device、product、scheduler、rule-eval 和产品脚本池 |
| data-writer | 仅管理端口 | PgBouncer、Valkey、写入用 taosAdapter、iam、product、S3 数据前缀读写、列举与独立计划维护连接 |
| data-api | gRPC 9000 | PgBouncer、Valkey、专用 taosAdapter、iam、product、device、scheduler、S3 导出与暂存 |
| script-p0、script-p1 | gRPC 9000 | 每池独立副本，调用 product 读取脚本源码 |
| push | HTTP 8080 | iam、device 和 iam 的 JWKS，承载 WebSocket 与 SSE |
| rule-eval | gRPC 9000、订阅 8080 | PgBouncer、Transit、Valkey、iam、产品与设备、command、alarm、notify-api、data-api、scheduler、script-r0 |
| rule-sink-分组 | 仅管理端口 | 独立组账号经 PgBouncer 访问受限表。向 rule-eval 请求逐次授权 |
| script-r0 | gRPC 9000 | 使用独立签发与验签配置，仅读取 rule-eval 批准的规则脚本 |
| alarm | gRPC 9000 | PgBouncer、Transit、S3、iam、产品与设备、rule-eval、notify-api、scheduler |
| notify-api | gRPC 9000 | PgBouncer、Transit、iam、alarm、rule-eval |
| notify-egress | 仅管理端口 | 仅访问 notify-api 的四个派发方法和明确批准的外发目标 |

常驻服务都访问 OTel Collector，除 script、notify-egress、iam-egress 外还访问 NATS。管理端口 9090 提供探针与指标，网络策略只允许 Prometheus 抓取。内部 Service 类型为 ClusterIP，脚本池使用无头 Service，gRPC 客户端从 DNS 解析到各就绪副本。ServiceMonitor 保留告警依赖的 `job`、`service` 短名。两个 data 单元分别使用工作负载名，所有脚本池共用 `script`，使用 `workload` 区分工作负载。每个目标另带 `release`。

IAM 出站单元使用独立的 `<release>-iam-egress-config` ConfigMap，键为 `iam.yaml`。以 [iam-egress.yaml](../../../configs/iam-egress.yaml) 为起点，按集群替换 OTel 地址和 `principal_token.keys` 中的 kid。为 `keyIDs.iam` 及轮换窗口中的 `additionalKeyIDs.issuers.iam` 逐个声明 `{service: iam, principal_types: [service]}`，按第 6 节先加公钥、再切签发方。出站单元只投影这些公钥和开发材料指纹。配置身份源网络时将平台网段列入 `egress.platformCIDRs`，仅在 `egress.destinations.iam-egress` 放行具体网段和 443、636 或 389 端口。批次 2 不开启企业登录。

主单元 `iam.yaml` 另补三组验签策略，分别对 `keyIDs.processor`、`keyIDs.scheduler` 和 `keyIDs.ota` 指定对应的服务名与 `principal_types: [service]`，调用权限由具体功能启用。仅主单元持有出站签名私钥（专用 PKCS#8 私钥，不与用户令牌共用，远端属性名为 `EXTERNAL_IDENTITY__PRINCIPAL_KEY__<KID>`，`<KID>` 是大写的 `keyIDs.iam`）和 `iot-iam` 的 `OSS__SECRET_KEY`。升级前准备[锁定桶与身份](../../../docs/design/p4-operations.md#34-对象存储)，网络只向主单元开放 S3 端口。

## 1. 准备依赖

1. 准备专用命名空间和默认拒绝策略，启用服务网格 mTLS 与 NetworkPolicy。需有 Metrics Server、Prometheus Operator、KEDA 和 External Secrets Operator，支持 `monitoring.coreos.com/v1` 的 ServiceMonitor（含 `scrapeProtocols`）、`keda.sh/v1alpha1` 的 ScaledObject 和 `external-secrets.io/v1` 的 ExternalSecret。按 [SEC-100 至 SEC-102](../../../docs/standards/security.md) 核对镜像与网络。
2. 按 [iotctl 手册](../../../docs/ops/iotctl.md) 准备数据库、角色、授权、JetStream 流和租约桶。为各服务建立独立的 NATS、Valkey、Transit 等账号及最小授权，准备 S3 桶和受限身份。告警、看板与 SLO 见 [observability](../../observability)。
3. 复制 [values.yaml](values.yaml) 到受控配置目录。按实际 Pod 的命名空间、标签、监听端口修改 `peers`。DNS 选择 `k8s-app`，其余依赖使用 `app.kubernetes.io/name`。校验 CNI、网格数据面和依赖端的入站规则。使用外部托管地址、NodeLocal DNS 或额外控制面连接时按需增加精确规则。
4. 指定 `image.repository` 与 `image.tag`。`environment` 取 `staging` 或 `prod`。生产为每个服务设置 `image.digests.<服务>` 为真实 `sha256` 摘要，并单独配置 `externalSecrets.prefix`。HPA 或 KEDA 持有副本数，PDB 限制自愿中断，资源规格需按生产压测校准。
5. 应用 release 名用小写字母开头，最多 40 个字符。下文以 `p1` 为例。应用和迁移访问层使用不同 release，部署在同一命名空间。数据库管理员在每组 taosAdapter 所在命名空间分别发布读端和写端的入站策略。

### 1.1 设备与北向入口

- `p1-mqtt` 为 LoadBalancer，`externalTrafficPolicy: Local` 保留源 IP，默认只开放 8883（TLS）与 8084（WSS），TLS 在 connector 终止。启用 `connector.plaintextTCP` 或 `connector.plaintextWS` 分别开放 1883 或 8083，同步变更监听与网络规则。明文有口令重放风险。若负载均衡器使用 PROXY protocol，配置 `mqtt.proxy_protocol.mode=require` 并限定可信来源网段。
- `p1-api` 的两个路径共用 HTTPS 域名与证书。默认采用 [F5 NGINX Ingress Controller 的注解](https://docs.nginx.com/nginx-ingress-controller/configuration/ingress-resources/advanced-configuration-with-annotations/)，设置 `ingress.className`、`host`、`tlsSecretName` 及 `peers.gateway`。核对入口保留 Host、覆盖客户端提供的转发头、禁用响应缓冲与上游重试、支持 WebSocket 升级。超时默认 90 秒，须覆盖三倍心跳间隔。优先将 `/api/v1/realtime/` 交给 push，其余 `/api/` 交给 apigw。外部自管入口时设 `ingress.enabled=false`，保留网关来源的精确网络规则。
- 首次发布先设 `ingress.realtime=false`。核对 push 的 CORS 允许来源与 `http_edge.trusted_proxies`，生产指定明确的合法来源与受信代理网段，禁止通配和携带 Cookie。push 就绪后启用实时路由，关闭时恢复该开关。
- 默认关闭托管订阅入口。指定获准租户 `subscriptions.tenants`、可信代理网段 `ingress.trustedProxies` 和 `ingress.ruleSubscriptions=true` 后，Ingress 与网络策略同步允许 `/ws/v1/ruleSubscriptions/` 直达 rule-eval。经 apigw 签票，入口必须覆盖 `X-Forwarded-Proto=https` 与客户端真实 IP，确保签票和升级用同一出口，拒绝不可信转发头。预先核对代理或入口控制器的全局设置。WSS 签票、拉取与续租还要求租户进入 `rollout.external`。停用此路径不会清空订阅积压。重建 SUB 后须变更 `subscriptions.streamEpoch` 并复核水位。

### 1.2 扩缩与容量

| 工作负载 | 默认副本数 | 触发指标 |
|---|---|---|
| connector | 4～5 | CPU 70% 或每 Pod 25000 个连接 |
| script 每池 | 2～6 | CPU 60% |
| data-api | 2～4 | CPU 70% |
| processor | 2～4 | `processor-uplink` 积压 |
| data-writer | 2～4 | `data-writer-tdengine`、`data-writer-latest`、`data-ingest-receipt` 与 `data-rule-exec` 积压 |
| command | 2～4 | `command-reply`、`command-status`、`command-timer` 积压 |
| rule-eval | 2～16 | 每个 EVENTS 分区的 `rule-eval`、SUB 的 `rule-sub-index` 积压与 CPU 70% |
| rule-sink 每组 | 2～8 | 本组 `SINK_<组>` 的 `rule-sink-<组>` 积压与 CPU 70% |
| alarm | 2～8 | CPU 70% |
| notify-api | 2～8 | NOTIFY 的 `notify-send` 积压与 CPU 70% |
| notify-egress | 2～16 | CPU 70% |
| iam-egress | 2～4 | CPU 70% |
| 其余服务 | 2～6 | CPU 70% |

- 为 connector 和新增工作负载预留跨主机反亲和所需的节点数。通过 `custom.metrics.k8s.io` 按 Pod 暴露 `iot_connector_connections`。若使用独立优先级，预置 PriorityClass 再指定 `dataPlanePriorityClass`，只对 connector、processor 生效。
- 按 [KEDA 的 JetStream 扩缩器](https://keda.sh/docs/2.21/scalers/nats-jetstream/) 配置 `keda.monitoringEndpoint`、`account`、`useHttps`。监控端口只向受控组件开放。部署方填写真实账号，核对能在监控端查到指定流与 durable。分区流每个消费者对应八个触发器，分别匹配 `UPLINK_0` 至 `UPLINK_7` 或 `EVENTS_0` 至 `EVENTS_7`。计时器使用单个 `TIMERS` 触发器。扩容取最大需求，KEDA 独占有队列触发器的工作负载。
- 启用遥测日志时，processor、data-writer 和 rule-eval 另有 Prometheus 触发器，按 `iot_telemetry_reader_lag_frames` 扩缩，阈值取自 `keda.telemetryLagFrames`。设置 `keda.prometheusAddress` 并确认 KEDA 能访问，指标须带 `namespace` 与 `release` 标签。每个分区同时只由一个副本处理，副本数超过 8 没有作用。每个组分开计算。监控账号默认为 `IOT`。
- `workloadResources`、`goMemoryLimit`、`workloadScaling`、`keda.lagThreshold` 是按设计预算选的起始值，压测后校准。扩大消费者规模前按[数据面契约](../../../docs/design/data-plane.md)重新核算 MaxAckPending。带持久消费者的 Deployment 更新时最多一个副本不可用，额外副本为零。script-r0 和 notify-egress 先起新副本。核对退出中的副本、连接和内存占用，告警与投递待办超出预算时先限制准入，按[容量与可靠性](../../../docs/design/p3-operations.md#5-容量和可靠性)复核。

容器的 `terminationGracePeriodSeconds` 按[入口放行检查](../../../docs/design/p3-operations.md#63-入口放行检查)为摘流、在途工作和连接关闭预留时间。alarm 与 data-api 的退出时限为 120 秒，容器宽限为 150 秒。data-writer、rule-eval、每个 rule-sink 和规则脚本池的退出时限为 45 秒，容器宽限为 60 秒。两个通知单元先摘流 5 秒，再用最多 30 秒关闭组件，容器宽限为 45 秒。connector 的容器宽限至少 180 秒，其他常驻进程为 60 秒。对照实际 ConfigMap 核实 `app.shutdown.drain_delay` 与 `app.shutdown.timeout` 之和小于容器宽限。

## 2. 配置与凭据

由部署方提供只含非敏感配置的 ConfigMap，挂载为 `/etc/iot/<服务>.yaml`。参照[配置文件](../../../configs/)的字段与[测试样例](../../../test/helm/fixtures_test.go)的环境差异，替换所有本机地址、示例值与开发签名材料。

| 对象 | ConfigMap 名 | 配置键 | 远端属性集合 |
|---|---|---|---|
| 常驻 | `p1-<工作负载>-config` | `<服务>.yaml` | `<prefix>/<工作负载>/serve` |
| 迁移 | `p1-<服务>-migrate-config` | `<服务>.yaml` | `<prefix>/<服务>/migrate` |

例如 `p1-data-writer-config` 与 `p1-data-api-config` 各提供 `data.yaml`，`p1-script-p0-config` 与 `p1-script-p1-config` 各提供 `script.yaml`。Chart 对应注入 `IOT_DATA_UNITS` 或 `IOT_SCRIPT_POOL__NAME`。服务间 gRPC 地址和 JWKS 地址按应用 release 生成，依赖地址由外置配置提供，须与 `peers` 选择的 Pod 一致。

- [ExternalSecret](https://external-secrets.io/latest/api/externalsecret/) 通过命名空间内的 `SecretStore` 逐项同步。远端属性名等于挂载文件名，例如 `DB__PASSWORD`。模板映射为 `IOT_<服务>_DB__PASSWORD_FILE`。使用只读卷、`defaultMode: 0400` 和非 root 身份 65532。按 [Kubernetes 卷权限说明](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/) 核查 `fsGroup` 对实际属组和权限的影响。
- 为[清理参与方](../../../docs/ops/iotctl.md#132-清理账号与-pgbouncer)分别在 `<prefix>/<工作负载>/serve` 增加 `PURGE__DB__PASSWORD`，每个服务单独生成。先准备数据库账号和 PgBouncer 用户，再部署 Chart。迁移、data-api、rule-sink 和外发单元不接收这些凭据。
- 迁移只需 `APP__DEV_SECRET_SHA256` 与 `MIGRATE__PASSWORD`。配置包含 `app`、`migrate`。iam 另需 `audit.retention` 和 `login_log.retention`，command 另需 `retention`，均与常驻服务一致。迁移直连主库，角色独立。iam 与 command 分区维护器通过专用连接执行 DDL，运行期的迁移口令只对这两个服务同步。
- 签发方持有私钥，验签方挂载对应公钥。将 `keyIDs` 与 `principal_token.keys`、`service_token.active` 及 IAM 的 `jwt.active`、`refresh.active` 对齐。按[开发材料策略](../../../docs/ops/development-secret-policy.md)挂载禁止清单。私钥、口令、Transit 令牌和明文清单都不写入 values、ConfigMap 或命令行。
- iam、product、device、pki、rule-eval、alarm、notify-api 使用 `kms.provider=transit` 和 HTTPS 地址。生产要求 IAM 的 `platform.require_login_allowlist=true`、网关的 `state_store.durable_replicas>=1` 并关闭公开 API 调试入口。网关与后端使用本次 release 的 DNS 名，例如 `dns:///p1-iam:9000`。按[配置规范](../../../docs/standards/configuration.md)核对连接、TLS、令牌受众及可信代理。
- connector 通过 `nats_signing.account` 指定账号公钥，只挂载受限签名种子 `NATS_SIGNING__SEED`，不挂载普通 NATS 口令。Valkey 必须启用 AOF 并支持 `WAITAOF`。`connector.waitReplicas` 设为每个分片的从库数，默认 1 对应 3 主 3 从。设得过小，换主可能丢失已确认的吊销与节点墓碑。设得过大，吊销与宕机回收都无法完成。用预置 Secret `connector.tlsSecretName` 提供 `tls.crt`、`tls.key`，用 ConfigMap `connector.policyConfigMapName` 提供设备信任链 `ca.crt` 和黑名单 `blocklist.yaml`（`cidrs`、`client_ids`）。整卷挂载，更新时核对 `iot_connector_config_reloads_total`。
- 脚本调用方的 ConfigMap 省略 `script.pools`、`script.dedicated` 和 `script.draining_pools`，避免 map 合并时保留已移除的池。Chart 统一注入目标、单次尝试和 2 秒超时。专属表键为小写带连字符的租户 UUID，值为活跃池名。至少保留一个共享池。脚本进程没有 NATS、数据库、缓存和 KMS 凭据。
- 下列只读命令列出所需的属性名，不读取远端值。`values` 指已审阅的非敏感部署参数文件。

```bash
helm template p1 deploy/helm/starling -f "$values" --show-only templates/external-secrets.yaml
helm template p1-access deploy/helm/starling -f "$values" --set-string migrationAccessFor=p1
```

### 2.1 数据读写隔离

两个 data 工作负载使用同一服务签名身份和不同的运行凭据。NATS、Valkey 用户名分别为 `data-api`、`data-writer`。写端通过 `peers.tdengineWriter` 以 `iot_writer` 连接。读端通过 `peers.tdengineReader` 以 `iot_reader` 连接。两组各配置至少两个独立 DNS 端点，后端选择器不得重叠，口令独立注入并定期轮换。只有 data-api 取得平台查询凭据、分页密钥及 apigw 和 rule 公钥。

[ADR-0046](../../../docs/adr/0046-tdengine-reader-write-risk-acceptance.md) 记载了开源版无法强制只读的风险。生产放行前须验证全部补偿措施，包含以下检查。

1. 读端实例禁用所有协议插件，SQL 规则只允许 `SELECT`。按 [TD-54](../../../docs/standards/database-tdengine.md) 核对实际 CNI 和网格行为。只有目标 release 的 data-api 能访问读端，且它无法访问写端。写端仅放行该 release 的 data-writer 与临时批准的 iotctl Job。核查其他 NetworkPolicy 没有额外授权，并限制创建带这些标签的 Pod 的权限。
2. 开启专用实例 SQL、STMT 日志，采集组件只读挂载 `/var/log/tdengine-reader/`，确认日志进 Loki、计数从 Collector 暴露且 `IotDataReaderAdapterWrite` 能告警。数据库健康通过 taosKeeper 采集，勿向通用抓取器开放专用实例。
3. 验证 schema 管理器的结构核对和告警。无结构变化的部分 schemaless 写入无法检测。升级 TDengine 或 taosAdapter 时重做 ADR 的测试矩阵。

### 2.2 上行来源、写入证明和维护账号

- 在旧写入者和原上行已封存并排空后，以 iotctl 初始化或复核流，保存 `source_epoch`、`baseline.json` 和独立的 `proof_epoch`。按[切换流程](../../../docs/design/p3-operations.md#62-本地及集群引导)检查单调水位、过滤与验证槽。二者皆为 UUIDv7，常规重启或升级不得重新生成。`ingest.blockSize` 与 iotctl 的建流清单一致，预置 1048576，较小场景可用 262144。两个单元都核验三副本。
- 创建只读 ConfigMap `p1-ingest`，键取以上三个文件名。processor 取来源代与激活清单，rule-eval 取证明代和来源代，data-writer 需要三项。data-api 与 data-writer 均接收活跃及排空中的产品脚本池名单。脚本重试池变更要同步复核授权与水位。
- processor 使用 StatefulSet 与无头 Service `p1-processor-instances`。集群须启用 [PodIndexLabel](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#pod-index-label)。每个序号只挂自身账号 `processor-<序号>` 的口令，来自 `<prefix>/processor-<序号>/serve` 的 `NATS__PASSWORD`。按 `workloadScaling.processor.maxReplicas` 预置连续槽位，默认 0～3。NATS 只允许当前来源代每个分区的同序号验证槽。轮换后须递增 `configRevision` 并逐个重启，`subPathExpr` 不会热更新。
- data-writer 以 `data_writer_app` 连接 PG。其维护口令由 `p1-ingest-plan-maintainer` 单独同步，远端路径为 `<prefix>/ingest-plan-maintainer/serve`，属性为 `NATS__PASSWORD`。配置 `writer.ingest.plan_maintainer_nats.servers` 指向同一总线。仅维护身份可推进 guard 并清理指定计划段，禁止读取正文。普通写入者不能清理计划。
- [离线补证与换代](../../../docs/design/p3-ingest-recovery.md)使用独立的 `ingest-recovery` 身份。按[授权清单](../../../docs/ops/local-environment.md#8-nats-生产环境-subject-授权方案)逐分区、已登记脚本池签发短期 NATS 凭据，只查询元数据并读取 PROC_GUARD。常驻工作负载、迁移 hook 与各访问层均不包含此身份。独立短期作业使用[专用配置](../../../configs/data-recovery.yaml)的受控副本、审批公钥、相应基线和获准的主库访问材料。按集群设置三副本与实际分区数。使用 JWT 时单独只读挂载 `.creds` 至 `recovery.nats.creds_path` 指向的路径，移除本地用户名及口令。作业完成后撤销授权并清理挂载。
- 配置 `objectIdentities` 为四个互不相同的访问标识。各自的 `OSS__SECRET_KEY` 来自所属工作负载。在 `iot-exports` 为 device、alarm 分别授予 `{tenant}/device/`、`{tenant}/alarm/` 的读写、列举权限。data-api 与 data-writer 在 `{tenant}/data/` 的权限相同，writer 用于清理导出和暂存对象。按[对象权限要求](../../../docs/design/p4-operations.md#34-对象存储)验证其他服务的前缀和整桶列举均被拒绝。
- 给 `objectIdentities.device` 增加 `iot-files/{tenant}/device/*` 的读写和列举权限，撤销 `iot-app` 对该桶的全部权限。设备文件预签名入口需保留原请求的 `Host`、查询参数、长度、类型与 `x-amz-checksum-sha256`。在实际网关验证摘要不符的 PUT 返回 400、改头返回 403，已上传的内容保持不变。内部 HEAD 携带 `x-amz-checksum-mode: ENABLED` 时应返回上传的摘要。

### 2.3 遥测日志

`telemetryLog.enabled` 默认为 `true`，覆盖 connector、processor、data-api、data-writer 和 rule-eval。Chart 不持有管理身份，按[启用手册](../../../docs/ops/telemetry-log.md)安排建流和引导。

1. 先为各账号增加授权，给 iotctl 设置 `IOT_IOTCTL_TELEMETRY__ENABLED=true` 并建流，再更新本 Chart。旧环境尚未建流时须显式保持 `telemetryLog.enabled=false`。
2. 所有副本升级并启用后执行 `iotctl nats telemetry bootstrap --execute`。它只在从未设置过开关时打开全部分区。登记之后不能改回 `false`，暂停使用时执行 `iotctl nats telemetry close --all --execute`。
3. NATS 授权不由本 Chart 管理，以[权限模板](../../nats/nats-server.conf)为准。connector 的授权写入 scoped signing key 的权限模板。

### 2.4 规则、告警、通知与外发

- 三个控制面分别提供应用池、平台池和独立 DEK 池。`DB__PASSWORD` 与 `DEK_DB__PASSWORD` 对应同一应用账号的两个连接池。平台池使用 `DB_PLATFORM__PASSWORD`。notify-api 另持独立 `PII_HMAC_KEY`。scheduler、rule、alarm 和 notify-api 各有 `PAGINATION__KEY`。命令许可 `rule_command_targets` 由 rule、command 采用同一份已审核修订，缺证据时保持空。
- 独立配置文件 `rule-sink.yaml`、`notify-egress.yaml`、`script-rule.yaml` 分别作为所在 ConfigMap 的 `rule.yaml`、`notify.yaml`、`script.yaml`。签发 kid 使用 `keyIDs.rule-sink-<组>`、`keyIDs.notify-egress` 和 `keyIDs.script-r0`。rule-eval 对脚本调用方只接受独立池公钥，令牌服务名仍为 `script`。对每个转发组配置独立的来访身份 `rule-sink-<组>`，限定单次投递授权。外发与脚本单元均不得挂入控制面 DEK、Transit、平台池、S3 或缓存材料。
- 告警补偿批准单写入 alarm 独立 ConfigMap 的 `alarm.yaml`，`repairs: []` 表示没有获准的补偿。按[告警消费与死信处理](../../../docs/design/alarm.md#102-消费与死信)核对授权范围和既有接管证据，记录配置修订并复核处理结果。
- 预发布示例以保留测试租户演示单组拓扑。生产必须覆盖该清单。空环境在值文件中将 `sink.groups.default` 与 `keyIDs.rule-sink-default` 同时置为 `null`。先建租户与组账号，按真实 ID 授权每组受限 PG、NATS、JetStream 流和验签权限，然后再添加 `sink.groups.<组>.tenants` 及对应 kid。租户只能属于一组。`sink.slotsPerGroup` 默认为 16，按每租户至少一个槽位分配，最多 256。多组策略在 eval 的 `sink.routes` 中按组声明资源、槽位、修订和证据，分组进程只加载自己的单组配置。Chart 注入的 `sink.bindings` 在启动时与真实路由核对。
- rule-eval 按原始发布回执核对归档时，允许读取 `$JS.API.STREAM.MSG.GET.RULE_EXEC` 与 `$JS.API.CONSUMER.INFO.RULE_EXEC.data-rule-exec`。仅授予精确流和消费者的权限。按[归档核销预算](../../../docs/design/p3-operations.md#55-可信样本与归档核销的增量)复核 `archive.rpcPerSecond` 和 `archive.reservedBytes`。M10 默认值为 40、5497558138880（5120 GiB），M1 参考值为 4、549755813888（512 GiB）。`archive.reservedBytes` 声明规则库为待核销载荷预留的总字节，安装前按实际磁盘调整，并单独预留索引、膨胀、WAL 和备份。补发仍须在业务配置中授权。
- 在每个已登记组的 NATS 授权中，为 rule-eval 授予精确的 `$JS.API.STREAM.INFO.SINK_<组>`，供核对流状态和审批补偿时使用。禁止授予 `$JS.API.STREAM.MSG.GET.SINK_<组>`。转发补偿批准单只挂载到 rule-eval 的 `rule.yaml`，`sink.repairs` 为空时不执行补发。
- `rollout.internal` 和 `rollout.external` 都是小写 UUIDv7 数组，默认显式置空。首次发布核验通过后，先将获准内部新动作的租户加入第一份清单，待八个相关工作负载全量就绪后，再把获准外部效果的子集加入第二份清单。两份清单都不接受通配符，生产禁用演示租户。收回授权时先撤外部效果，确认所有副本完成切换后再撤内部动作，保留历史查询、取消、结果核对与审计。清单变化不会授予设备权限、开放端点或扩大业务对象范围。
- 公网默认关闭。只允许在 `egress.destinations.<工作负载>` 为已登记转发组或 notify-egress 逐项列出 `cidr` 与 `port`。先登记实际平台、节点、Pod、Service、控制面和公开基础设施的完整 `egress.platformCIDRs`。Chart 拒绝覆盖禁址的网段或未获准端口，对每一对目标单独生成 TCP 许可。应用还需在外置配置中审批域名、协议、精确资源和修订，单独核实 DNS、TLS、网格、节点端防火墙与 CNI 的实际拒绝结果。只配置 NetworkPolicy 不会启用通知渠道或转发目标。
- 每日 UTC 00:10、00:20、00:30 和 00:40 依次由 `p1-part-sched`、`p1-part-rule`、`p1-part-alarm` 和 `p1-part-notify` 运行 `migrate partitions`。禁止同一作业重叠，只用迁移访问层。保留三个失败记录。核对未来三个月的分区后再查 UTC 02:00 起的孤儿巡检，后者由 scheduler 的 cron 触发，不授予 DDL。

## 3. 首次部署和升级顺序

[Helm 的 pre-install 钩子](https://helm.sh/docs/topics/charts_hooks/) 先于普通资源执行。迁移 Secret 与 NetworkPolicy 由独立的访问层 release 提供，避免首次启动等待同一 release 尚未创建的资源。迁移访问层默认生成十份迁移 ExternalSecret 和十份 NetworkPolicy。读端、写端访问层各生成一份入站 NetworkPolicy。

```mermaid
flowchart TD
  P["准备集群、外置配置与依赖"] --> T["在数据库命名空间安装读端、写端访问策略"]
  T --> A["安装或更新迁移访问层"]
  A --> S{"十份迁移凭据已同步"}
  S -->|否| H["停止发布，核对凭据、授权与依赖"]
  S -->|是| I{"全新库"}
  I -->|是| M["初始化 TDengine 账号，预执行 PG 迁移后引导 IAM、导入 PKI"]
  M --> B{"首次安装应用"}
  I -->|否| B
  B -->|是| W["安装写端、调度与接入依赖，预先执行十个迁移 Job"]
  W --> C{"固定超级表、各分区消费者与调度分片已就绪"}
  C -->|否| H
  C -->|是| R["升级为完整应用，先执行十个迁移 Job"]
  B -->|否| R
  R --> D["确认各工作负载就绪，核对监控和读写隔离后开放流量"]
```

请先阅读 [P3 升级与恢复手册](../../../docs/ops/p3-upgrade.md)，仅在授权集群执行部署命令。`ns` 是应用命名空间，`readns` 和 `writens` 分别是 `peers.tdengineReader.namespace` 和 `peers.tdengineWriter.namespace`。首次发布前保留入口侧的流量限制，在各服务与权限核对通过后解除。

保留 P2 时，提前为旧服务的 Pod 模板及运行中副本加上与发布环境一致的 `starling.io/environment` 标签，保持原有 Deployment 选择器不变。验证旧 Pod 与访问层都已完整匹配后再切换网络策略。标签缺失会使旧副本在默认拒绝策略下中断连接。

已有环境升级 processor 之前，先在 Valkey 的每个主从节点为用户 `processor` 增加 `%R~iot:node:index`，[步骤与漏做的影响](../../../docs/ops/local-environment.md#62-valkey)见本地环境手册。

```bash
helm upgrade --install p1-reader deploy/helm/starling -n "$readns" -f "$values" \
  --set-string readerAccessFor=p1 --set-string readerClientNamespace="$ns" --wait
helm upgrade --install p1-writer deploy/helm/starling -n "$writens" -f "$values" \
  --set-string writerAccessFor=p1 --set-string writerClientNamespace="$ns" --wait
helm upgrade --install p1-access deploy/helm/starling -n "$ns" -f "$values" \
  --set-string migrationAccessFor=p1 --wait
for svc in iam product device pki scheduler command data rule alarm notify; do
  kubectl -n "$ns" wait --for=condition=Ready --timeout=180s "externalsecret/p1-$svc-migrate"
done
```

按 [TDengine 账号手册](../../../docs/ops/tdengine-accounts.md) 初始化或核对账号。部署方为 `iotctl tdengine accounts` 准备单独的短期 Job，应用 Chart 不持有 root 凭据。

1. 为本次 Job 指定唯一名称 `job`，在 `ns` 中运行。其 Pod 模板设置 `app.kubernetes.io/name=iotctl`、`app.kubernetes.io/instance=p1` 与 `starling.io/environment`，取值必须与应用一致。核对集群的 Job 控制器会设置 `batch.kubernetes.io/job-name` 标签。
2. 仅在上述 `p1-writer` 与 `p1-access` 两条命令末尾各追加 `--set-string writerJobName="$job"`，更新两层授权。前者临时允许该 Job 访问写端。后者增加该 Job 的出站策略，只允许 DNS 与写端。确认规则生效后再创建作业。禁止使用读端进行初始化。
3. 核对执行结果，删除作业并撤销短期凭据。用原命令重发两层授权，验证临时许可已移除。若要在非生产环境执行 `simulator verify`，按 TD-54 单独限制到读端，验收后撤销。

首次空库在发布服务前用以下命令检查迁移清单。将十个迁移作业交由受控引导流程执行并确认完成。应用发布时幂等重复执行 `migrate up`。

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

首次安装应用前，确认访问层、全部外置配置与凭据就绪。按 [data 首次上线顺序](../../../docs/design/data.md#18-发布与回滚) 先部署 data-writer 和它所需的 iam、product、device 及脚本池。同时准备 [scheduler](../../../docs/design/scheduler.md#18-发布与回滚) 和接入所需的 pki。此阶段没有 MQTT 或北向入口、processor、command、script-r0 及新增业务单元。EVENTS 采用 Interest 保留策略，匹配的消费者建立之前发布的消息会丢失。写端的 schema 与指令日志由不同的 leader 管理，必须分别核验。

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
nats consumer info INGEST_RECEIPTS data-ingest-receipt
nats consumer info RULE_EXEC data-rule-exec
```

通过以上检查和第 2 节的专用读端验证后，升级为完整应用。后续升级也用下列命令。`writerBootstrap` 只用于新安装，禁止升级时启用或通过回滚恢复到引导版本。已有 P1 应用升级时，先阻止设备上行、指令创建等新流量，确认没有待处理的上行或指令，再升级并按上述步骤核对超级表与消费者，最后放行。更新外置配置或轮换密钥后递增 `configRevision`，确认凭据同步版本并重启对应 Pod。密钥轮换按服务手册保留验签重叠窗口。

```bash
helm upgrade p1 deploy/helm/starling -n "$ns" -f "$values" \
  --set writerBootstrap=false --wait --timeout 25m
nats consumer info TIMERS processor-timer
nats consumer info TIMERS command-timer
```

- P2 切换前封存源、排空旧处理者与写入者，撤销旧凭据并逐节点复核旧连接已退出。先停止并移除旧 processor Deployment 及扩缩控制，再引入同名 StatefulSet，防止重复占槽。原有 data-writer-tdengine 消费者原位扩展过滤，禁止删除重建。保留基线、验证槽和写入证明的恢复清单。
- 按[生产持久消费者清单](../../../docs/design/p3-operations.md#63-入口放行检查)核对 UPLINK、EVENTS、TIMERS、DOMAIN、TASKS、INGEST_RECEIPTS、RULE_EXEC、SUB、NOTIFY 和各组 SINK。确认每个分区、过滤、账户、分片与数据水位，核对健康探针、域内读写隔离和外发禁令后才可解除流量限制。关闭 Ingress 不会停止后台投递。
- 单元灰度可设 `image.canary.rule-eval`、`rule-sink-<组>`、`alarm`、`notify-api`、`notify-egress` 和 `script-r0`。规则和通知的迁移、维护作业跟随各自控制面的摘要。
- 分阶段升级时，先设置 `image.canary.data-writer` 为新摘要。迁移 Job 先用新写端镜像执行兼容旧读端的扩展，再滚动写端。写端稳定后更新 `image.digests.data` 并移除该覆盖，滚动读端。脚本池先用 `image.canary.script-p1` 更新 p1，观察失败率、时延和子进程退出 30 分钟后更新 `image.digests.script` 并移除覆盖。
- 增加脚本池时先加入 `script.standbyPools` 并验证就绪，创建重试 durable 与授权后移入 `script.pools`。移除时先从活跃池移入 `script.drainingPools`，processor 继续处理积压。清空后转为待命，移除 durable 与授权，最后从待命列表删除。三个列表须互斥，更新时同步修订专属表。

失败时保存迁移输出和告警，检查事件、角色、网络与凭据。失败的钩子 Job 最多保留一天，下次同名钩子会替换旧作业。保留访问层和外置数据，服务仅回滚到兼容版本，数据库按 [PG-50](../../../docs/standards/database-postgresql.md) 只前滚。不得回退吊销状态。

## 4. 本地验证

使用 Helm 4.3.3、Docker Compose v2 和仓库 Go 工具链运行 `make lint-helm`。此目标检查三个访问层和应用模板，通过 Go 加载器读取渲染的临时凭据，核对监听端口、依赖地址、退出时限、镜像、选择器、探针、资源、权限与迁移钩子。检查同时离线展开 Compose 示例，核对迁移和 IAM 一次性作业的凭据范围。密钥由测试随机生成。检查不会安装 Chart、启动容器或联系集群。

## 5. 轮换 IAM 用户令牌和刷新密钥

`keyIDs.jwt` 与 `keyIDs.refresh` 分别对应外置 `iam.yaml` 的 `jwt.active` 和 `refresh.active`。`additionalKeyIDs.jwt` 与 `additionalKeyIDs.refresh` 只为 IAM 服务挂载重叠期所需的其他密钥，两个列表默认为空。所有 kid 在 `keyIDs` 和两个列表中均须唯一，使用小写字母开头的字母数字串，最多 32 个字符。Chart 不修改外置配置，也不会自动切换签发密钥。

下表以应用 release `p1` 为例。两类密钥可以独立轮换，每个阶段递增 `configRevision`，按第 3 节更新应用，检查 `p1-iam` 的 ExternalSecret 已同步且所有 IAM 副本均已就绪。

| 阶段 | `keyIDs.jwt` | `additionalKeyIDs.jwt` | `keyIDs.refresh` | `additionalKeyIDs.refresh` |
|---|---|---|---|---|
| 预发布新密钥 | `iam1` | `[iam2]` | `refresh1` | `[refresh2]` |
| 切换 active | `iam2` | `[iam1]` | `refresh2` | `[refresh1]` |
| 各自的重叠期结束 | `iam2` | `[]` | `refresh2` | `[]` |

1. 在 `<prefix>/iam/serve` 添加 `JWT__KEYS__IAM2__PRIVATE_KEY` 或 `REFRESH__KEYS__REFRESH2__KEY`，保留旧属性。将新 kid 加到对应列表，保持原 active。切换 JWT 前，确认 JWKS 已同时发布两把公钥且网关与 push 已刷新。
2. 在外置配置中修改对应的 active，同步将新 kid 移入 `keyIDs`、旧 kid 移入 `additionalKeyIDs`。如需回滚到旧 active，保留两套材料。
3. 按 [IAM 轮换手册](../../../docs/ops/runbooks/iam/key-rotation.md)分别计算退役时间。JWT 旧密钥保留至最后一个旧访问令牌过期并经过时钟偏差宽限期，刷新密钥保留至旧会话绝对超时。先从对应列表移除旧 kid，待发布完成再按手册清理远端旧材料。

## 6. 轮换内部调用签名

按签发身份配置 `additionalKeyIDs.issuers`。例如在 `rule` 签名仍用 `rule1` 时，将 `additionalKeyIDs.issuers.rule` 设为 `[rule2]`，并在接收方的外置配置中为新 kid 预置同一身份与允许主体类型。模板仅在需要验签的工作负载增加公钥。验证所有接收方同时接受两个 kid，再将 `keyIDs.rule` 切到 `rule2`、重叠列表切到 `[rule1]`。每一阶段都递增 `configRevision`，验证全部副本后再继续。私钥的远端属性名都带 kid，切换前先写入新属性并保留旧属性，缺少时新 Pod 无法挂载，旧副本继续服务。旧签发停止至少 60 秒且超过允许时钟偏差后，检查无旧令牌再撤旧公钥与远端材料。
