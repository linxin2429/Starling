# Starling 身份与模型服务

本 Chart 部署 [P1](../../../docs/architecture/platform-design.md#10-分阶段实施) 的五个应用。本地全栈仍用 Compose。数据库、消息系统、网格、控制器由集群提供，全量依赖和生产 HA 演练在 P5 交付。

| 工作负载 | 内部端口 | 依赖及专用配置 |
|---|---|---|
| iam | gRPC 9000、JWKS 8080 | 独立的应用池、DEK 池与分区维护直连池，Valkey、Transit，JWT、刷新令牌与内部公钥策略 |
| product | gRPC 9000 | PgBouncer、Transit、iam、device |
| device | gRPC 9000 | PgBouncer、Transit、S3、iam、product。将 `oss.access_key` 设为授权的访问标识，`oss.secret_key` 由凭据卷提供 |
| pki | gRPC 9000 | PgBouncer、Transit、iam、device。先用隔离作业导入 CA 密封包，签发进程不挂载根私钥或导入凭据 |
| apigw | HTTP 8080 | Valkey、四个后端和 iam 的 JWKS。仅这个 HTTP 入口接入集群入口控制器 |

所有服务都访问 NATS 和 OTel Collector。管理端口 9090 提供探针与指标，网络规则只允许 Prometheus Pod 抓取。Service 均为 ClusterIP。ServiceMonitor 的 `jobLabel` 和抓取重标记保留告警使用的 `job`、`service` 短名。

## 1. 准备依赖

1. 准备专用命名空间和默认拒绝策略，启用服务网格 mTLS 与 NetworkPolicy。需有 Metrics Server、Prometheus Operator 和 External Secrets Operator，支持 `monitoring.coreos.com/v1` 的 ServiceMonitor（含 `scrapeProtocols`）和 `external-secrets.io/v1` 的 ExternalSecret。按 [SEC-100 至 SEC-102](../../../docs/standards/security.md) 核对镜像与网络。
2. 按 [iotctl 手册](../../../docs/ops/iotctl.md) 准备数据库、角色、授权、JetStream 流和租约桶。为各服务建立独立的 NATS、Valkey、Transit 等账号及最小授权，准备 S3 桶和受限身份。告警、看板与 SLO 见 [observability](../../observability)。
3. 复制 [values.yaml](values.yaml) 到受控配置目录。按实际 Pod 的命名空间、标签、监听端口修改 `peers`。DNS 选择 `k8s-app`，其余依赖使用 `app.kubernetes.io/name`。校验 CNI、网格数据面和依赖端的入站规则。使用外部托管地址、NodeLocal DNS 或额外控制面连接时按需增加精确规则。
4. 指定 `image.repository` 与 `image.tag`。`environment` 取 `staging` 或 `prod`。生产为每个服务设置 `image.digests.<服务>` 为真实 `sha256` 摘要，并单独配置 `externalSecrets.prefix`。HPA 持有副本数，PDB 限制自愿中断，资源规格需按生产压测校准。
5. 应用 release 名用小写字母开头，最多 40 个字符。下文以 `p1` 为例。应用和迁移访问层使用不同 release，部署在同一命名空间。

## 2. 配置与凭据

由部署方提供只含非敏感配置的 ConfigMap，挂载为 `/etc/iot/<服务>.yaml`。参照[配置文件](../../../configs/)的字段与[测试样例](../../../test/helm/fixtures_test.go)的环境差异，替换所有本机地址、示例值与开发签名材料。

| 对象 | ConfigMap 名 | 配置键 | 远端属性集合 |
|---|---|---|---|
| 服务 | `p1-<服务>-config` | `<服务>.yaml` | `<prefix>/<服务>/serve` |
| 迁移 | `p1-<服务>-migrate-config` | `<服务>.yaml` | `<prefix>/<服务>/migrate` |

- [ExternalSecret](https://external-secrets.io/latest/api/externalsecret/) 通过命名空间内的 `SecretStore` 逐项同步。远端属性名等于挂载文件名，例如 `DB__PASSWORD`。模板映射为 `IOT_<服务>_DB__PASSWORD_FILE`。使用只读卷、`defaultMode: 0400` 和非 root 身份 65532。按 [Kubernetes 卷权限说明](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/) 核查 `fsGroup` 对实际属组和权限的影响。
- 迁移只需 `APP__DEV_SECRET_SHA256` 与 `MIGRATE__PASSWORD`。配置包含 `app`、`migrate`，iam 另需与常驻服务一致的 `audit.retention` 和 `login_log.retention`。迁移直连主库，角色独立。iam 分区维护器也要通过专用连接执行 DDL，运行期的迁移口令只对 iam 同步。
- 签发方持有私钥，验签方挂载对应公钥。将 `keyIDs` 与 `principal_token.keys`、`service_token.active` 及 IAM 的 `jwt.active`、`refresh.active` 对齐。按[开发材料策略](../../../docs/ops/development-secret-policy.md)挂载禁止清单。私钥、口令、Transit 令牌和明文清单都不写入 values、ConfigMap 或命令行。
- 四个业务服务使用 `kms.provider=transit` 和 HTTPS 地址。生产要求 IAM 的 `platform.require_login_allowlist=true`、网关的 `state_store.durable_replicas>=1` 并关闭公开 API 调试入口。网关与后端使用本次 release 的 DNS 名，例如 `dns:///p1-iam:9000`。按[配置规范](../../../docs/standards/configuration.md)核对连接、TLS、令牌受众及可信代理。
- 下列只读命令列出所需的属性名，不读取远端值。`values` 指已审阅的非敏感部署参数文件。

```bash
helm template p1 deploy/helm/starling -f "$values" --show-only templates/external-secrets.yaml
helm template p1-access deploy/helm/starling -f "$values" --set-string migrationAccessFor=p1
```

## 3. 首次部署和升级顺序

[Helm 的 pre-install 钩子](https://helm.sh/docs/topics/charts_hooks/) 先于普通资源执行。迁移 Secret 与 NetworkPolicy 由独立的访问层 release 提供，避免首次启动等待同一 release 尚未创建的资源。访问层只生成四份迁移 ExternalSecret 和四份 NetworkPolicy。

```mermaid
flowchart TD
  P["准备集群、外置配置与依赖"] --> A["安装或更新迁移访问层"]
  A --> S{"四份迁移凭据已同步"}
  S -->|否| H["停止发布，核对 SecretStore 与授权"]
  S -->|是| I{"全新库"}
  I -->|是| M["预执行迁移后引导 IAM、导入 PKI"]
  M --> R["发布应用 release"]
  I -->|否| R
  R --> J["四个迁移 Job 依次执行 up"]
  J --> D["运行五个服务并核对指标和端到端结果"]
```

仅在授权集群执行部署命令。`ns` 是目标命名空间。

```bash
helm upgrade --install p1-access deploy/helm/starling -n "$ns" -f "$values" \
  --set-string migrationAccessFor=p1 --wait
for svc in iam product device pki; do
  kubectl -n "$ns" wait --for=condition=Ready --timeout=180s "externalsecret/p1-$svc-migrate"
done
```

首次空库在发布服务前用以下命令检查迁移清单。将四个迁移作业交由受控引导流程执行并确认完成。应用发布时幂等重复执行 `migrate up`。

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

新装或升级时，访问层和凭据就绪后再发布应用。更新外置配置或轮换密钥后递增 `configRevision`，确认凭据同步版本并重启对应 Pod。密钥轮换按服务手册保留验签重叠窗口。

```bash
helm upgrade --install p1 deploy/helm/starling -n "$ns" -f "$values" --wait --timeout 25m
```

失败时保存迁移输出和告警，检查事件、角色、网络与凭据。失败的钩子 Job 最多保留一天，下次同名钩子会替换旧作业。保留访问层和外置数据，服务仅回滚到兼容版本，数据库按 [PG-50](../../../docs/standards/database-postgresql.md) 只前滚。不得回退吊销状态。

## 4. 本地验证

使用 Helm 4.3.3、Docker Compose v2 和仓库 Go 工具链运行 `make lint-helm`。此目标分别检查访问层和应用模板，通过 Go 加载器读取渲染的临时凭据，核对字段、脱敏、镜像、选择器、探针、资源、权限与迁移钩子。检查同时离线展开 Compose 示例，核对迁移和 IAM 一次性作业的凭据范围。密钥由测试随机生成。检查不会安装 Chart、启动容器或联系集群。

## 5. 轮换 IAM 用户令牌和刷新密钥

`keyIDs.jwt` 与 `keyIDs.refresh` 分别对应外置 `iam.yaml` 的 `jwt.active` 和 `refresh.active`。`additionalKeyIDs` 只为 IAM 服务挂载重叠期所需的其他密钥，两个列表默认为空。所有 kid 在 `keyIDs` 和两个列表中均须唯一，使用小写字母开头的字母数字串，最多 32 个字符。Chart 不修改外置配置，也不会自动切换签发密钥。

下表以应用 release `p1` 为例。两类密钥可以独立轮换，每个阶段递增 `configRevision`，按第 3 节更新应用，检查 `p1-iam` 的 ExternalSecret 已同步且所有 IAM 副本均已就绪。

| 阶段 | `keyIDs.jwt` | `additionalKeyIDs.jwt` | `keyIDs.refresh` | `additionalKeyIDs.refresh` |
|---|---|---|---|---|
| 预发布新密钥 | `iam1` | `[iam2]` | `refresh1` | `[refresh2]` |
| 切换 active | `iam2` | `[iam1]` | `refresh2` | `[refresh1]` |
| 各自的重叠期结束 | `iam2` | `[]` | `refresh2` | `[]` |

1. 在 `<prefix>/iam/serve` 添加 `JWT__KEYS__IAM2__PRIVATE_KEY` 或 `REFRESH__KEYS__REFRESH2__KEY`，保留旧属性。将新 kid 加到对应列表，保持原 active。切换 JWT 前，确认 JWKS 已同时发布两把公钥且网关已刷新。
2. 在外置配置中修改对应的 active，同步将新 kid 移入 `keyIDs`、旧 kid 移入 `additionalKeyIDs`。如需回滚到旧 active，保留两套材料。
3. 按 [IAM 轮换手册](../../../docs/ops/runbooks/iam/key-rotation.md)分别计算退役时间。JWT 旧密钥保留至最后一个旧访问令牌过期并经过时钟偏差宽限期，刷新密钥保留至旧会话绝对超时。先从对应列表移除旧 kid，待发布完成再按手册清理远端旧材料。
