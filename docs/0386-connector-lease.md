# 0386 接入节点的墓碑确认落盘，并限制旧实例续租

| 项目 | 内容 |
|---|---|
| 编号 | 0386 |
| 日期 | 2027-01-01 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [ADR-0072 评审意见](adr/0072-connector-write-lease.md)、[反例清单第 02、03 条](design/counterexample-backlog.md)、[connector 第 6.10 节](design/connector.md#610-节点租约与回收者)、[0382](0382-adr-review.md) |

## 一、计划

### 1.1 背景与目标

Valkey 换主会丢失没有复制的墓碑。丢失后，已被回收的实例可以重新取得租约，而回收者已经发出离线事件。旧实例对账只补回会话条目，不补发上线，设备实际在线却一直显示离线，直到重连。

完成 ADR-0072 评审意见列出的三项改进，使单次换主和长时间暂停都不能让已回收的实例恢复租约，并使死节点留下的会话条目不再压掉离线事件。

### 1.2 范围

- 做：
  1. 立碑由副本确认落盘后才清理会话和发离线事件，遇到已有墓碑也重新确认。
  2. processor 因设备已重连而不发离线事件之前，核对会话所在节点的租约。
  3. 距最后一次确认的签发满 12 小时后，租约键缺失时拒绝续租。
- 不做：跨分片的写入截止、NATS KV 租约、租约中断后强制断开重连。

### 1.3 方案要点

- **立碑**　`Tombstone` 改走已有的 `persist`，脚本与 `WAITAOF` 在同一条连接上发送。墓碑脚本每次都重新写入，`WAITAOF` 因此总能等到本次写入的偏移量。回收者每轮处理一个节点之前都执行立碑，不因观测到墓碑而跳过。确认失败时本轮不清理，下一轮重试。
- **核对租约**　processor 先批量读会话，只在至少有一条会被判为已重连时，才用 `pkg/session` 现有的 `Reader.Nodes` 读一次节点索引，整批共用。索引分数是租约到期时间，回收者只对分数已过期的节点立碑，因此分数没有过期就说明节点没有被回收，误差不超过主机间的时钟偏差。
- **签发时间**　取租约分片执行续约脚本时的 `TIME`，由脚本返回，节点在下次续约时带回。首次创建没有上次签发时间，不检查。判断只在键缺失时进行，正常续约的节点每 5 秒更新一次签发时间，与进程运行了多久无关。12 小时是墓碑保留时间的一半。
- 先建立两个小模型并检查，再修改代码。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector、processor |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 格式不变。会话所在节点的租约无效时，多发一条旧 epoch 的 OFFLINE |
| 配置 / 部署 | Valkey 用户 `processor` 增加 `iot:node:index` 只读权限，须先于新版 processor 生效 |

### 1.5 风险与回滚

- 从库不可用期间无法确认墓碑，宕机节点的会话推迟回收，由 `IotConnectorReaperBacklog` 告警发现。
- 新版 processor 先于 ACL 更新上线时，读取节点索引得到 `NOPERM`，按 `session_read` 降级，多发旧 epoch 的 OFFLINE。失败计入共用的 Valkey 熔断，平时会被同批的会话读取成功清零，熔断刚恢复的观察期内则会使它再次打开。
- 新旧版本混跑期间，旧版回收者不等确认，旧版节点不检查签发时间，旧版 processor 不核对租约，三项保证在全部副本升级后才成立。
- 三项都可以随镜像单独回退，键与事件格式没有变化。回退 processor 后多余的只读权限不影响运行。

### 1.6 验证方式

- `make tla SPEC=access`，每项保护都有去掉后的反例。
- 每项改动都用旧实现跑一次新用例，确认因预期原因失败。
- 受影响模块的单元测试、connector 与 processor 的集成测试、三主三从换主测试、`make lint-helm`、`make docs-lint` 和改动文件的静态检查。
- 全仓集成、全栈冒烟和 `make ci` 与同批 0383～0385 合并后统一执行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/connector/internal/data/registry/lease.go`、`lua/renew.lua`、`lua/tombstone.lua` | 立碑改走 `persist`。续约带上次签发时刻，返回本次签发时刻或 0 |
| 修改 | `services/connector/internal/biz/reaper/reaper.go` | 观测到墓碑也重新立碑并确认，确认前不清理 |
| 修改 | `services/connector/server/runtime.go`、`wire.go` | 节点保存最后一次确认的签发时刻，续约被拒绝时断开全部连接并退出 |
| 修改 | `services/processor/internal/biz/status.go`、`ports.go`、`internal/data/session.go` | 判为已重连之前核对会话所在节点的租约，整批至多读一次节点索引 |
| 修改 | `deploy/valkey/start.sh`、`deploy/compose/smoke.sh` | `processor` 用户增加 `%R~iot:node:index`，冒烟检查核对能读索引、不能写索引、不能读其他节点键 |
| 修改 | `deploy/helm/starling/values.yaml`、`README.md` | 说明 `connector.waitReplicas` 的取值和授权的先后，默认值 1 不变 |
| 新增 | `services/connector/internal/data/registry/tombstone_integration_test.go` | 一主一从 Cluster 上的确认失败、重新确认和换主用例 |
| 修改 | connector、processor 的单元与集成测试，`test/chaos/connector/lease_integration_test.go` | 见 2.3 节 |
| 新增 | `docs/design/tla/access/LeaseFailover.*`、`ReconnectVerdict.*` | 两个模型和九份反例 |
| 修改 | `docs/design/tla/access/NodeLease.expired.violation.cfg` | 只改注释，说明该反例的续约不检查签发时间 |
| 修改 | connector、processor、共享契约、反例清单、ADR-0072、环境与升级手册、两份处置手册、变更日志、未解决的问题 | 同步现行行为、授权和升级次序 |

### 2.2 与计划的偏差

- 第 3 项只在租约键缺失时检查年龄。立碑以键缺失为条件，键仍在就说明节点刚续约过，此时拒绝只会误伤应答一直丢失的健康节点。
- 索引更新失败时，续约仍返回已确认的签发时刻。否则索引所在分片长期故障会使正常续约的节点在 12 小时后退出。
- `registry.wait_replicas` 的默认值没有改动。Helm 为 1，对应总体设计的 3 主 3 从。本地 Compose 为 0，只有单节点。`env=prod` 时配置校验已拒绝 0。补充了应等于每分片从库数的说明。
- 公共测试容器没有 ACL，漏配授权测不出来。processor 的适配器用例改为读取 `deploy/valkey/start.sh` 中该用户的实际授权。
- 独立审查没有发现阻断问题，用变异找出两处没有用例保护的代码：节点保存签发时刻，以及已有墓碑也要重写。两处都补了用例。processor 的授权由 `iot:node:*` 收窄到只读 `iot:node:index`，前者还能读到全部租户的停用状态。
- 按审查建议细化了模型。`LeaseFailover` 的租约改为占两步，能检查租约仍在时不得拒绝。`ReconnectVerdict` 把两次读取分开，证明必须先读会话再读节点索引，代码注释和设计同步写明。

### 2.3 验证结果

**模型**　`make tla SPEC=access` 全部符合预期。`LeaseFailover` 有 23,884 个不同状态，`ReconnectVerdict` 有 176 个，九份反例分别命中指定性质，已有模型的状态数不变。

**旧实现失败，新实现通过**　用 `go test -overlay` 换回旧文件，用例不变。

| 改动 | 旧实现的结果 | 新实现 |
|---|---|---|
| 立碑确认 | `TestTombstoneFailover` 预期「WAITAOF 落盘副本数不足」，实际没有错误 | 通过。从库中断时两次立碑都报错，恢复并确认后换主，旧实例续约被拒绝 |
| 已有墓碑重新确认 | `TestTombstoneConfirmation` 失败，回收者没有重新立碑就开始清理 | 通过 |
| 墓碑脚本遇到已有墓碑就返回，不重写 | `TestTombstoneFailover` 中第二位领导者立碑，预期副本数不足，实际没有错误 | 通过 |
| 节点不保存签发时刻 | `TestNodeFailureHandling` 预期因签发过久退出，实际正常运行 | 通过 |
| 签发时间 | 「键缺失且已满期限」和迟到登记用例预期 0，实际返回新的签发时刻 | 通过。未满期限、租约仍在、本机时钟快慢一天都按预期续约 |
| 核对节点租约 | `TestDebounceNodeLeases`、`TestDebounceFire` 的两个新增子用例失败。集成用例「会话所在节点已宕机」等不到 OFFLINE | 通过，且不计降级 |
| 授权 | `TestValkeyAdapters` 报 `NOPERM No permissions to access a key` | 通过，写会话和节点仍被拒绝 |

**模块测试**　以下均使用 `-race -shuffle=on -count=1`。

- processor 全模块含集成测试通过。
- connector 全模块含集成测试通过。
- 三主三从 `TestLeaseReplicaLoss` 通过，没有复制的墓碑 `WAITAOF` 返回 1 和 0，换主后消失，已确认的对照墓碑仍在。
- `TestTombstoneFailover` 在 CPU 占满时连续 6 次通过，`internal/biz/reaper` 连续 30 次通过。
- device 的状态合并用例通过，较旧 epoch 的 OFFLINE 不覆盖新会话的 ONLINE。

**立碑确认的耗时**　临时容器一主一从、每秒刷盘、`WAITAOF 1 1`，随机间隔发送，五组各 120 次。中位数 443～511 毫秒，P90 为 800～842 毫秒，最大 1,093 毫秒，没有超过默认的 1.5 秒时限。

**新增的 Valkey 调用**　每个待回收节点每轮一次立碑加 `WAITAOF`。processor 每批到期判定至多一次 `ZRANGEBYSCORE`，没有设备重连时为零。上线、上行和续约不增加调用。

**其他检查**　`make lint-helm` 使用 CI 固定的 Helm 4.3.3 并核对摘要，通过。改动文件的静态检查、`make docs-lint` 和 `scripts/verify-observability-rules.sh --grafana` 通过。

**整批验证**　0383～0386 合并后统一执行，0392、0394 两个测试修复排在它们之前。

| 检查 | 结果 |
|---|---|
| `make generate`、`make lint-breaking` | 只有注释变化，契约兼容 |
| `make test-integration`（无分片） | 314 个包通过，用时 13 分钟 |
| `make ci` | 退出码 0，变更行覆盖率 94.52%（69/73） |
| `make lint-helm` | 通过 |
| `make tla`（全部主题） | 得到的 765 项结果都符合预期，含 command、access 两个改动主题的全部配置。`telemetry-log` 的 `Commit` 另有 10 份反例因 TLC 自身死锁没有执行，本批没有改动该主题 |
| 隔离的全栈环境 | 42 个常驻服务健康，`make seed` 成功，`make smoke` 22 项通过。`make load SCENARIO=smoke` 有效，386 条上行与 60 条指令记录没有缺失、多余或不符 |
| 真实链路核对 | processor 账号只多了节点索引的只读权限，Valkey 没有预期之外的越权记录，防抖没有降级 |

全栈冒烟在 0392、0394 之前执行，两者只改测试代码。`make ci` 前几次失败的原因是两个偶发失败的用例（0392、0394）、一处问题登记的写法，以及改动测试文件后集成覆盖率失效，均已处理并重跑。

### 2.4 遗留问题与后续事项

- 回收后才生效的登记仍会留下没有索引的条目，使下行指向已退出的节点，直到设备下次上线。同节点重连时，迟到的移除仍可能删掉新会话的索引。已在[未解决的问题](open-issues.md)中收窄，是否采用跨分片写入截止待定。
- 立碑确认计入后，5 万会话的最坏回收时间约 35.6 秒，略超 connector G4 的 35 秒。须在回收专项中复测，已登记到[未解决的问题](open-issues.md)。
- 从库不可用期间，宕机节点的会话不回收，设备保持在线状态，直到从库恢复。主从同时丢失数据不在保证范围内。
- 租约分片的时钟向前跳变 12 小时以上，或 Valkey 连续不可用满 12 小时后恢复时，租约全部过期且都超过签发期限。租约在受影响分片上的全部节点会同时被拒绝，断开所有设备并重启。此时无法排除墓碑已过期，因此保持拒绝。这一影响由代码推导得出，没有实际拨动时钟验证。
- 「实际在线却显示离线」由换主用例、续约用例和模型分段覆盖，没有从设备接入到状态展示的全链路用例。12 小时和 24 小时用提前的签发时刻和缩短的墓碑 TTL 代替，没有实际等待。
