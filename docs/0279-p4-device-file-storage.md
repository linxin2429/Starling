# 0279 P4 DO-2 设备文件的摘要、分段读取与桶授权

| 项目 | 内容 |
|---|---|
| 编号 | 0279 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [DO-2](design/p4-device-ops.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

支持分片读取和上传完整性核对，隔离设备文件的读写权限。

### 1.2 范围

- 做：`pkg/oss` 摘要、HEAD 摘要、`GetRange`、响应头覆盖，SeaweedFS 中 `iot-device` 对 `iot-files` 的授权，同时移除 `iot-app` 对 `iot-files` 的授权。`deploy/compose/smoke.sh` 中 `iot-app` 的读写正例与 `iot-device` 的拒绝用例在同一次提交改用 `iot-edge`，并断言 `iot-app` 访问 `iot-files` 被拒绝。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 DO-2 为准。沿用现有模块依赖方向，以独立测试核对成功、失败与边界行为。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、对象存储 |
| API / proto | 不改变已有 RPC |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | SeaweedFS 设备文件授权及 Compose 冒烟测试 |

### 1.5 风险与回滚

放宽桶授权会越权访问，联动更新冒烟测试并校验拒绝路径。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

第 16 节对象存储用例，`iot-app` 与其他身份访问 `iot-files` 被拒。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/oss/range.go` | 按租户键读取指定字节区间，限制为 32 MiB，核对响应区间和实际长度，在错位、超长、短读或连接中断时丢弃部分数据 |
| 新增 | `pkg/oss/device_file_test.go`、`pkg/oss/device_file_integration_test.go`、本记录 | 协议样例、摘要转换 fuzz、响应头覆盖、分段读取、直连与经过反向代理的真实上传下载 |
| 修改 | `pkg/oss/object.go`、`pkg/oss/presign.go`、`pkg/oss/doc.go` | 签入并返回 Base64 编码的校验头，HEAD 请求校验和并返回小写十六进制的整对象 SHA-256，签入可选下载响应头 |
| 修改 | `deploy/seaweedfs/start.sh`、`deploy/compose/smoke.sh` | 仅向设备身份开放设备文件路径，通用身份改用边缘桶做读写正例，核对四种其他业务身份的拒绝行为 |
| 修改 | `docs/design/p4-device-ops.md`、`docs/ops/local-environment.md`、`deploy/helm/starling/README.md` | 记录共享库接口和多网关验证结果，更新本地授权与集群外置 S3 网关的验收要求 |
| 删除 | 无 | 保留原有对象操作及服务接口 |

### 2.2 与计划的偏差

- alarm、data 已把三参数的 `PresignGet` 放入接口，保留原签名并用 `PresignGetWithOptions` 暴露下载头覆盖。两者共用签名逻辑，未指定覆盖值时结果相同。
- SigV4 的签名时间与有效期只精确到秒。GET 和 PUT 都先校验有效期在 1 秒到 7 天内，再向下取整，返回到期时刻与 URL 一致。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.42%。
- `go test -race -shuffle=on -count=1 -coverprofile=tmp/unit.cover ./pkg/oss` 通过，覆盖率 98.6%。`golangci-lint run --allow-parallel-runners ./pkg/oss/...` 无问题。
- 在 pkg 模块执行 `go test -fuzz=FuzzDeviceChecksum -run '^FuzzDeviceChecksum$' -fuzztime=30s -parallel=2 ./oss` 通过，执行 369408 次。设备协议 §7.5 的十六进制值与 Base64 头一致。
- `go test -race -count=1 -shuffle=on -tags integration -coverprofile=tmp/integration.cover ./pkg/oss` 通过。SeaweedFS 4.52 对内容不符返回 400，对改动或缺失校验头返回 403。同一地址再次上传不同内容时原对象不变。下载头覆盖、篡改拒绝、上传开始后过期、HEAD 无摘要和分段读写均符合预期。
- `go test -race -count=1 -shuffle=on ./services/device/internal/data ./services/alarm/internal/data ./services/data/internal/data/stage` 通过。
- `bash -n deploy/compose/smoke.sh`、`sh -n deploy/seaweedfs/start.sh` 通过。抽取现有 Compose 的 seaweedfs、s3-init、aws-cli 启动独立项目，执行 `check_s3` 通过。设备身份读写成功，通用、告警及 data 的两个身份访问设备文件均被拒绝。
- 用 `docker compose up --wait` 启动隔离集群，含三个 master、三个 volume（双副本）、两个 filer 共用 PostgreSQL、两个 S3 网关和 Nginx。用 `iot-device` 身份在 `iot-files` 重跑上述上传下载用例，并按 32 MiB 和 16 字节两段重组同一对象，摘要一致。代理日志确认两台网关均收到请求。测试项目、凭据和卷已清理。

### 2.4 遗留问题与后续事项

- 本仓库的应用 Chart 连接外置存储，未包含 SeaweedFS 集群安装模板。已验证多网关与反向代理拓扑，实际 Kubernetes 集群的入口、TLS 与权限仍需随部署复核。
- 设备 `complete` 把缺失摘要映射为 500 的行为由 DO-11 接入。`iot-app` 的固件桶、归档桶权限分别由 OT-14、IA-05 收回。
