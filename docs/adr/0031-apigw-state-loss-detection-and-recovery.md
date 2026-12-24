---
status: 已接受
date: 2026-12-24
decision-makers: 仓库所有者 + 架构组
---

# ADR-0031 apigw 的吊销表以「纪元 + 强制刷新」恢复、租户封禁表以「同步标记 + 全量重建」恢复，两个 durable 以 DeliverNew 创建

## 背景与问题

ADR-0026 约定 4 规定 iam 经 `dom.iam.token.revoked` 把会话吊销与用户授权版本下限交给 apigw，apigw 以 durable `apigw-dom-token` 写入自有 Valkey 中的吊销表，并在末项写明「apigw 吊销表丢失时以 `DeliverByStartTime(now − 20m)` 重放 DOMAIN 重建」。约定 10 规定租户封禁按 `aggregate_version` 合并，iam 设计第 9.3 节另要求启动、封禁表丢失或新环境部署时经 `InternalService.ListTenantStates` 全量重建。落到 apigw 设计（`docs/design/apigw.md`）时发现：

1. 按时间重放需要另建 consumer：MQ-44 禁止业务数据使用临时 consumer；`deploy/nats/nats-server.conf` 只授权两个固定 durable 名，没有 `CONSUMER.DELETE`；已存在的 durable 不能修改起始位置；`pkg/mq.ConsumerSpec` 也没有 `OptStartTime`。要么为每次重建登记并授权新的 durable 名，要么删除重建同名 durable（期间可能丢消息），都需要额外的部署授权与运维步骤。
2. 两张表都没有规定「如何发现自己丢了」。Valkey 实例重建、数据清空或误删后，读不到吊销条目与读到「没有被吊销」无法区分，读不到封禁条目与「租户正常」无法区分，任何恢复手段都无从触发。同一 Valkey 上的 AK/SK nonce 表丢失后，时间窗内被截获的签名请求可以再成功一次。
3. durable 首次创建时的起始位置未规定。默认 `DeliverAll` 会重放 DOMAIN 7 天内的全部事件；而 durable 丢失后（NATS 数据丢失）重新创建时，无论用哪种起始位置都可能漏掉丢失期间的吊销。
4. ADR-0026 约定 6 要求 apigw 每个副本 core 订阅 `dom.iam.permission.changed`。但 apigw 只负责认证，不使用 `pkg/authz`，权限判定由各服务的 grpcx 拦截器完成（SEC-50、API-122）；iam 设计当时也只把 `perm_ver` 早期拒绝列为「可选」。保留这个订阅需要 apigw 维护每个租户的版本表，收益只是少一次后端调用。

本 ADR **部分取代 ADR-0026**：替换落地约定 4 的末项（吊销表丢失时以 `DeliverByStartTime(now − 20m)` 重放重建），并取消落地约定 6 中「含 apigw」的订阅要求（apigw 不订阅 `dom.iam.permission.changed`、不做 `perm_ver` 早期拒绝）；同时补充两张表与 nonce 表的丢失检测、写入持久性与 durable 的起始位置。ADR-0026 的其余约定（判定不比较时间、sid 并集与 `min_user_version` 取最大值、条目 TTL 20 分钟、租户状态按版本合并、`dom.iam.permission.changed` 对使用 `pkg/authz` 的服务副本（含 iam）的 core 广播、`dom.iam.app.changed` 对 apigw 副本的 core 广播等）不变，ADR-0026 仍为「已接受」。

问题：apigw 的吊销表、租户封禁表与 nonce 表如何发现自己已丢失（含部分丢失），丢失后如何在不放行已吊销会话、不放行已停用租户、不重复接受已用过的签名的前提下恢复？两个 durable 首次创建时从哪里开始投递？

## 决策驱动因素

- 安全不退化：任何丢失场景下，已吊销会话的访问令牌与已停用租户的请求都不能被放行，已经被接受过的 AK/SK 签名请求不能再被接受（fail closed）。
- 恢复不依赖人工与额外授权：不新增 durable 名、不新增 `CONSUMER.DELETE` 授权；消息转入 DLQ、durable 新建等可由 apigw 自己发现的情况自动处置。
- 可用性：Valkey、NATS 的故障不阻止新副本就绪；丢失与缺口在请求路径上 fail closed，而不是阻塞启动。
- 架构边界：LAY-41（不读 iam 的存储）、LAY-43（不在每个请求上同步调用 iam）、MQ-44（不用临时 consumer）。
- 时效：正常路径吊销与封禁 P99 5 秒内生效；恢复期间对用户的影响有界、可预期。
- 多副本：apigw 不使用 leader，任一副本都能完成检测与恢复，并发执行结果一致。
- 职责最小：apigw 不使用 `pkg/authz`，不为早期拒绝维护每租户版本表（收益只是少一次后端调用）。

## 备选方案

- 吊销表：
  - E1：纪元 + 强制刷新。吊销表带一个「纪元」（表初始化时刻）；纪元未满访问令牌最长寿命 + 偏差（20 分钟）时，签发早于纪元的用户访问令牌一律要求刷新，由 iam 按 PostgreSQL 中的会话状态决定能否刷新
  - E2：登记一个固定名的重建 durable（如 `apigw-dom-token-rebuild`），重建时删除后以 `DeliverByStartTime(now − 20m)` 重新创建并消费到追平
  - E3：删除并以起始时间重建 `apigw-dom-token` 本身
  - E4：接受丢失：吊销表丢失后 20 分钟内的已吊销会话仍可访问
  - E5：吊销表改存 NATS KV 或 PostgreSQL（持久化，不再需要重建）
- 租户封禁表：
  - T1：同步标记 + 全量重建。标记与封禁条目放在同一个 Valkey 键里，标记缺失即视为表不可信：请求返回 `UNAVAILABLE` 并触发 `ListTenantStates` 全量重建
  - T2：只在进程启动时重建，运行中不检测丢失
- durable 起始位置：
  - S1：`DeliverNew`，并在 durable 将新建或有序号缺口时重置吊销表纪元、使封禁表失效
  - S2：默认 `DeliverAll`
- 部分丢失（宕机、主从切换丢失最近写入）：
  - P1：消费者在 ack 前以 `WAITAOF` 确认写入已在本地落盘并在指定数量的副本上 fsync
  - P2：记录主节点 run id，变化即重置纪元
  - P3：吊销状态放到单独的 standalone 或 Sentinel 实例
- `perm_ver` 早期拒绝：
  - A1：apigw 不订阅 `dom.iam.permission.changed`，陈旧令牌由各后端 authz 判定
  - A2：按 ADR-0026 约定 6 订阅并维护每租户版本表

## 决策结果

选择：「E1 + T1 + S1 + P1 + A1」。E1 不需要任何新的 NATS 授权与 consumer，丢失期间也不放行已吊销会话（刷新由 iam 按会话的权威状态判定，已吊销会话刷新必然失败）；代价只是丢失后 20 分钟内用户各刷新一次访问令牌。T1 把「表是否完整」变成每次请求都能读到的事实，丢失后自动恢复。S1 让新建的 durable 不重放无用的历史事件，durable 丢失或消息过期造成的缺口由纪元重置与封禁表失效兜底。P1 让「已 ack」等于「已持久化」，覆盖单节点宕机与主从切换，不依赖人工。A1 让 apigw 只做认证。

落地约定：

1. **吊销表纪元**：Valkey 键 `iot:apigw:{rev}:epoch`，值为初始化时 Valkey `TIME` 的毫秒数，无 TTL。初始化用单键脚本「不存在才写入」（`SET NX`），多个副本并发初始化只有一个生效。吊销条目（`iot:apigw:{rev}:sid:*`、`iot:apigw:{rev}:uv:*`）与纪元共用 hash tag `{rev}`，在单机、Sentinel、Cluster 下都位于同一个 slot，也就是同一个分片；纪元缺失即视为吊销表已丢失。
2. **请求判定**：每个用户访问令牌在一次往返（pipeline）内同时读取 sid 吊销标记、`(租户, 用户)` 的 uv 下限与纪元。纪元缺失时由该请求初始化纪元并按新纪元判定；`now − 纪元 < 20 分钟` 且令牌 `iat < 纪元 + 偏差余量`（默认 2 秒，吸收 iam 与 Valkey 的时钟偏差与 `iat` 的秒级截断）时返回 `TOKEN_REFRESH_REQUIRED`（`iot.authn.v1`，客户端刷新后重试）。读 Valkey 失败一律 `UNAVAILABLE`（503），不放行。20 分钟是 `revocation.entry_ttl`；它成立的前提是 apigw 拒绝 `exp − iat` 超过其 `user_token.ttl` 的用户令牌，且 iam 的签发 TTL 不超过 apigw 的 `user_token.ttl`。
3. **durable 起始位置、缺口与纪元重置**：`apigw-dom-token` 与 `apigw-dom-tenant` 声明为 `DeliverNew`，不重放历史事件。新建时 `pkg/mq` 在调用下述回调之前记录 stream 的 `LastSeq`，以 `LastSeq + 1` 为起始序号创建，因此回调执行期间发布的事件不会丢失（可能重复投递，由幂等合并吸收）；durable 已存在时沿用原起点。确保 durable 在后台组件内按 1s 起、上限 30s 退避重试，不阻塞就绪、不让进程退出。确保时先查询 durable：不存在（将新建），或已存在但 `AckFloor.Stream + 1 < DOMAIN.State.FirstSeq`（未消费的消息已按保留期过期）时视为「有缺口」，在创建或开始拉取**之前**调用回调（`pkg/mq.ConsumerSpec.OnGap`）；回调失败则不创建、不拉取，退避重试。`apigw-dom-token` 的回调把纪元**覆盖**为当前时刻；`apigw-dom-tenant` 的回调以一条 `HDEL` 删除 `_synced` 与 `_gen` 并触发一次异步重建，请求路径在重建完成之前返回 503，已经在进行的重建也无法写入 `_synced`。进程在任何时刻退出，下次启动仍能查到缺口，回调再次执行；并发启动或「回调成功、创建失败」只会多覆盖一次纪元（或多删一次标记），属于安全方向。缺口的判定条件可以收窄以减少误报，但不得漏报。其余情况下纪元只在缺失时由请求路径写入（约定 2）。
4. **消息转入 DLQ 的自动处置与运维重置**：消费者的消息转入 DLQ 时（Permanent、超过 MaxDeliver、MAX_DELIVERIES 通告补转；`pkg/mq.ConsumerSpec.OnDeadLetter`）由 apigw 自动处理：`apigw-dom-token` 覆盖纪元（与约定 3 的重置相同）；`apigw-dom-tenant` 在已同步的表上触发全量重建（按版本合并本来就是安全的，不删除 `_synced`，避免一次全局 503）。处置由后台组件执行，Valkey 不可用时持续退避重试直到成功。`apigw-dom-token` 的处理器另把 `now − occur_time ≥ entry_ttl` 的事件视为已过期并跳过（受影响的令牌都已过期），重投总时长覆盖 `entry_ttl`，暂时性 Valkey 故障不会让仍然有效的吊销事件进入 DLQ。`apigw revocation reset-epoch`（覆盖纪元）只用于自动处置失败与回滚。
5. **租户封禁表**：Valkey 哈希 `iot:apigw:tenant:states`，字段为租户 ID → `状态:aggregate_version`，另有字段 `_synced`（最近一次全量重建完成的时刻）与 `_gen`（哈希实例标识）。事件与全量列表一律经单键脚本按版本比较合并，只接受更大的版本；事件另设跳变上限（超过「已存版本 + 上限」不写入，触发全量重建），全量列表经 gRPC 直接来自 iam，不设上限。请求只以 `_synced` 是否存在判定：缺失时返回 `UNAVAILABLE` 并触发异步全量重建。重建开始时以 `HSETNX` 写入随机的 `_gen` 并读回当前值 g，逐页合并 `ListTenantStates` 的结果，结束时脚本比对 `_gen` 仍为 g 才写 `_synced`，否则按失败（`lost`）退避重试；哈希中途丢失后 `_gen` 随之消失，因此不会被误标为完整。并发重建（多副本同时启动、滚动发布）共用同一个 `_gen`，互不作废；重建过程中不删除 `_synced`，只在完成时把它更新为新的完成时刻，在已同步的表上重建不影响请求。任一副本都可重建，合并幂等，不使用 leader。每个副本启动时都在后台发起一次全量重建（不论 `_synced` 是否存在，失败时退避重试直到成功），不阻塞就绪；已通过认证的请求遇到表中没有的租户时同样回源重建（iam 契约「遇到未知租户时回源」）并有界等待，仍未知则返回 503，代租户的目标租户确定不存在时返回 `TENANT_NOT_FOUND`；AK 解析之前的租户段预过滤在认证之前执行，遇到未知租户返回 `SIGNATURE_INVALID`，不触发重建；每个副本另按固定间隔做一次周期对账。「全部副本停机超过 DOMAIN 7 天保留期」的情形由约定 3 的缺口判断覆盖。
6. 标记放在封禁条目所在的同一个哈希键中、纪元与吊销条目放在同一个 hash slot（hash tag `{rev}`，在单实例、Sentinel 和 Cluster 下都位于同一节点）中，保证「数据丢失则标记一并丢失」；nonce 键（`iot:nonce:apigw:*`）与吊销条目、纪元在同一套 Valkey 部署中，整体丢失时纪元同样缺失（约定 8）。Valkey 必须使用 `maxmemory-policy noeviction` 并开启 AOF，不会单独淘汰其中的键；本地配置见 `deploy/valkey/valkey.conf`，生产部署须同样配置。
7. **写入持久性**：`apigw-dom-token`、`apigw-dom-tenant` 消费者写入后，在同一连接上执行 `WAITAOF 1 <replicas> <timeout>` 再 ack；`<replicas>` 取配置 `state_store.durable_replicas`（本地单节点为 0，生产至少为 1），`<timeout>` 取 `state_store.waitaof_timeout`（默认 1500ms）。返回的本地或副本计数小于要求时不 ack，按普通错误退避重投；合并本身是幂等的。纪元覆盖写入（约定 3、4 与运维重置）与 `_synced` 的删除也照此处理。这样「已 ack」就等于「已在本地落盘，并已在副本上 fsync」，主机宕机和主从切换都不会丢失已 ack 的条目；Cluster 下经键所在节点的客户端发送，保证 `WAITAOF` 落在执行写入的节点。apigw 依赖 Valkey 开启 AOF；`appendonly` 关闭时 `WAITAOF` 报错，消费者不 ack（fail closed）。`WAITAOF` 属于 `@slow @connection`，`APP_CMDS`（`+@all -@admin -@dangerous`）允许它，由 `test/integration/apigw` 的 ACL 集成测试与 `make smoke` 确认。
8. **nonce 表恢复**：AK/SK 路径在 nonce 占用之后、读取封禁哈希的同一次 pipeline 中读取纪元；纪元缺失时按约定 2 同样初始化。`now − 纪元 < 2 × aksk.window`（默认 10 分钟）期间，`X-Iot-Timestamp < 纪元 + 偏差余量`（按秒截断后比较）的签名请求返回 `SIGNATURE_EXPIRED`，客户端以新时间戳与 nonce 重签。窗口取 2 × 时间窗：纪元之前截获的请求时间戳 T < 纪元 + 时间窗，最晚在 T + 时间窗之前都仍在时间窗内。`X-Iot-Timestamp` 已被签名并由 `AKSKVerifier.Verify` 校验，中间件在 `Verify` 返回后读取比较，不需要修改 `pkg/authn` 接口。
9. **apigw 不订阅权限变更广播**：apigw 不使用 `pkg/authz`，不做 `perm_ver` 早期拒绝，因此不订阅 `dom.iam.permission.changed`，`deploy/nats/nats-server.conf` 不授予 apigw 对该 subject 的订阅权限。陈旧令牌由各后端服务的 authz 判定（`ErrStalePermission` → `TOKEN_REFRESH_REQUIRED`）。MQ-19 的受控例外中，`dom.iam.permission.changed` 只对使用 `pkg/authz` 的服务副本广播，`dom.iam.app.changed` 对 apigw 副本的广播不变。

### 影响

**正面**

- 不新增 durable 名与 NATS 授权，正常恢复不需要运维步骤；ADR-0026 中需要 `DeliverByStartTime` 的 pkg 能力（`OptStartTime`）不再需要。
- 丢失（含宕机与主从切换造成的部分丢失）可被检测或不会发生，恢复自动完成，且恢复期间不放行已吊销会话、已停用租户与已用过的签名。
- 新建 durable 不重放 7 天的历史吊销事件。
- 依赖故障期间新副本仍能就绪（只要 iam 的 JWKS 可访问）。
- apigw 少一个 core 订阅和对应授权，也不需要每个租户的版本表。

**负面**

- 吊销表丢失（或 durable 将新建 / 有缺口、DLQ 处置、运维重置）后 20 分钟内，签发早于纪元的访问令牌都要刷新一次，iam 的刷新量出现一次尖峰：活跃会话约 5 万（P1 基线），客户端在下一次请求（轮询周期约 10～30 秒）时集中刷新，峰值约 1700 次 / 秒，而不是平时的约 60 次 / 秒。缓解：刷新本身有每会话 10 次 / 分钟的限流；apigw 的刷新单独按 IP 计数（`anon_refresh`，1200 次 / 分钟、突发 300），不占用登录与验证码的 IP 额度，单个出口 IP 约 30 秒内可放行约 900 个会话的刷新；客户端对 429 / 503 按 `Retry-After` 退避；指标 `iot_apigw_revocation_epoch_resets_total` 与告警 `IotApigwRevocationEpochReset` 让运维知道发生了自动重置。iam 能否承受该峰值由 P5 压测确认。
- 纪元判定重新用到了令牌的 `iat`，只在恢复窗口内使用，偏差余量默认 2 秒；iam 副本时钟快于 Valkey 超过余量时，恢复窗口内可能放过一个「纪元前签发、`iat` 却晚于纪元 + 余量」的令牌。缓解：各节点 NTP 同步（毫秒级），余量可配置。
- 恢复窗口内刚刷新得到的令牌若 `iat` 仍落在余量内会再次被要求刷新（最多持续余量时长），客户端需对连续的 `TOKEN_REFRESH_REQUIRED` 退避。
- nonce 恢复窗口内，时钟比 Valkey 慢 d 的客户端在至多 d（≤ 时间窗）内得到 `SIGNATURE_EXPIRED`；重置或 durable 新建前一刻在余量内签名的请求会被拒一次。原客户端时钟偏快时，时间戳 T ∈ [纪元 + 余量, 纪元 + 时间窗) 的已截获请求仍可重放一次，暴露量受客户端时钟超前量限定。请求路径写入的 nonce 不等待落盘，宕机或主从切换丢失最近约 1 秒的 nonce 时（纪元仍在），这些签名同样可再重放一次（apigw 设计 R-6）。Cluster 下 nonce 分散在各分片，只丢失不含 `{rev}` 的分片时纪元仍在，该分片上的 nonce 丢失不会被发现，时间窗内的签名可再重放一次，留待 P5 拓扑评审。
- 每次 ack 前等待 `WAITAOF`，everysec 下最多再加约 1 秒，消费者需要并发处理或批量等待；吊销事件频率很低，仍在 5 秒 P99 内。遗留的只有运维把 `durable_replicas` 配得低于实际拓扑这一配置风险：生产配置校验要求 `durable_replicas` ≥ 1；副本不足时 `WAITAOF` 计数不足、消费停滞，由消费者停滞告警发现（fail closed）。
- 全部吊销条目集中在一个 slot 上，Cluster 扩容不会分散这部分数据与读取。现有估算是不到 1 万个键、小于 1 MB、每秒约 2000 次 pipeline 读，单分片足够，代价可以接受。
- 带过滤条件的 durable 的缺口判断会误报：DOMAIN 保留期（7 天）内没有匹配的事件，而其他事件已经过期时，ack floor 停在旧位置，落后于 stream 起点（NATS 2.15.2 实测）。误报期间每次确保 durable（副本启动、组件重建）都会再触发一次纪元重置，或封禁表标记的删除与重建，直到有新的匹配事件被确认。结果偏保守，不会放行，但重建完成之前已认证请求返回 503。租户事件稀少，这种情况在租户变更不频繁的部署中会经常出现，应按约定 3 收窄判定条件。
- NATS 不可用期间启动的副本，要等 NATS 恢复、durable 确保完成后才能发现缺口；在此之前它与仍在运行的副本使用同一份 Valkey 状态，风险等同于「NATS 不可用 → 吊销和封禁延迟」。
- 吊销侧 DLQ 处置的待处理标记只存在进程内，Valkey 恢复之前进程重启会丢失标记；此时已有 critical 告警，runbook 据告警手工执行 `reset-epoch`。
- 租户封禁表缺失期间，已认证请求一律 503，直到重建完成（P1 规模单页 1000 个租户，通常 1 秒内；同一副本两次重建的开始时间至少间隔 `tenant_state.rebuild_min_interval`，默认 5 秒，首次部署或 durable 重建时可能延续约 5 秒）。

### 确认方式

- 单测（Fake 时钟）：纪元缺失时初始化并要求刷新；纪元未满 20 分钟时 `iat` 早于纪元 + 余量要求刷新、晚于则放行；满 20 分钟后不再比较；sid 吊销优先于刷新判定；nonce 恢复窗口内时间戳早于纪元 + 余量拒绝、晚于放行，满 2 × 时间窗后不再比较；状态写入失败时不 ack；吊销事件超过 `entry_ttl` 跳过；租户事件跳变超过上限不写入并触发重建；`pkg/authn` 拒绝 `exp − iat` 超过 TTL 的用户令牌。
- 集成测试（testcontainers Valkey + NATS）：删除纪元键后旧令牌被要求刷新、新令牌放行；删除纪元与 nonce 键后重放同一个签名请求返回 401 `SIGNATURE_EXPIRED`；吊销键和纪元在同一 slot（`CLUSTER KEYSLOT` 或比较 go-redis 的 slot 计算结果）；`appendonly no` 时 `WAITAOF` 报错、消费者不 ack；`WAITAOF` 计数不足时不 ack；运行中删除 durable 后组件重建，纪元被覆盖；durable 只在回调成功之后创建（`pkg/mq` 测试），进程重启与组件重建走同一条确保路径；人为制造序号缺口后重启，`_synced` 被删除随后完成重建；两个 durable 分别注入 Permanent 与超过 MaxDeliver 的消息：纪元被覆盖、租户表完成重建，Valkey 停止期间转入 DLQ 的情况在 Valkey 恢复后完成处置；删除封禁哈希后请求 503 并在重建后恢复、已停用租户在重建后仍被拒；重建中途删除哈希不会被标记为完整；两个副本共用同一份状态都能就绪，后启动的副本重建期间两者都不返回 503；NATS 停止时 apigw 启动后能就绪并处理已认证请求；Valkey 停止时 apigw 启动后能就绪，匿名路由可用、已认证请求返回 503。
- `make smoke`：apigw 用户订阅 `dom.iam.permission.changed` 被拒绝。
- 指标：`iot_apigw_revocation_epoch_resets_total{reason}`（`missing`、`consumer_gap`、`dlq`、`manual`；`manual` 只在 `reset-epoch` 子命令的进程内计数，以命令输出为准）、`iot_apigw_tenant_state_rebuilds_total{trigger,result}`、`iot_apigw_tenant_state_events_total{result}`、`iot_apigw_state_store_errors_total{op}`。

## 各方案优缺点

### E1 纪元 + 强制刷新

- 好，因为不需要新的 consumer 与授权，恢复自动且立即生效。
- 好，因为刷新路径由 iam 按 PostgreSQL 中的会话状态判定，比重放事件更权威（不受 DOMAIN 保留期与 DLQ 影响）。
- 坏，因为恢复窗口内所有用户刷新一次；恢复窗口内依赖 `iat` 与时钟。

### E2 固定名的重建 durable

- 好，因为恢复后不影响用户。
- 坏，因为需要登记与授权第三个 durable 以及 `CONSUMER.DELETE`，重建期间需要「追平」判定，`pkg/mq` 要支持起始时间；DLQ 中的事件同样无法重放到重建 durable。

### E3 删除并重建同名 durable

- 坏，因为删除与重建之间的事件会丢失，且所有副本共享该 durable，重建期间正常消费中断。

### E4 接受丢失

- 坏，因为违反 iam 目标 G3（吊销即时生效），已被强制下线的会话最长 20 分钟仍可访问。

### E5 持久化吊销表

- 好，因为不再需要重建。
- 坏，因为每个请求的判定改为访问 PostgreSQL 或 NATS KV，延迟与依赖都更重；apigw 没有 PostgreSQL（总体设计 §2 只给 apigw 分配 Valkey），引入新存储的代价远大于收益。

### T2 只在启动时重建

- 坏，因为运行中 Valkey 数据丢失后，已停用租户会被放行到下一次重启。

### S2 默认 DeliverAll

- 坏，因为首次创建时重放 DOMAIN 7 天内的全部吊销事件（结果正确但量大、拖慢启动），且仍不能覆盖 durable 丢失期间的事件。

### P1 ack 前 WAITAOF

- 好，因为「已 ack」即「已持久化」，同时覆盖单节点宕机与主从切换，不需要检测或人工介入。
- 坏，因为每次 ack 多等待最多约 1 秒，且依赖 AOF 与正确的副本数配置。

### P2 主节点 run id 变化即重置纪元

- 坏，因为只覆盖主从切换，不覆盖单节点宕机丢失最近 1 秒写入；每次切换都触发一次全量刷新尖峰；封禁哈希的部分丢失还需另行处理。

### P3 吊销状态单独部署实例

- 坏，因为平台的 Valkey 只有一套部署，为 apigw 另起 standalone 或 Sentinel 会增加部署和运维面，且仍需解决该实例自身的部分丢失。是否为安全状态单独部署实例留待 P5 拓扑评审（apigw 设计 Q7）。

### A2 按 ADR-0026 约定 6 订阅权限变更广播

- 坏，因为 apigw 要为早期拒绝维护每租户版本表、增加一个 core 订阅与授权，收益只是少一次后端调用；判定最终仍由各服务 authz 完成。

## 相关链接

- 设计文档：[docs/design/apigw.md](../design/apigw.md) 第 5.1、5.2、5.6、5.7、6.1、6.2、7.1、9、12、13、19 节；[docs/design/iam.md](../design/iam.md) 第 6.3、9.3 节
- 部分取代：[ADR-0026](0026-session-refresh-family-and-revocation-fanout.md) 落地约定 4 末项、落地约定 6 中 apigw 的订阅
- 改动记录：[0037 P1 apigw 设计与契约](../0037-apigw-design-and-contracts.md)、[0038 pkg 前置任务](../0038-pkg-apigw-prereq.md)、[0040 吊销、租户封禁与代租户](../0040-apigw-revocation-tenant-delegation.md)、[0110 P2 服务设计依赖的 ADR](../0110-p2-design-adrs.md)
