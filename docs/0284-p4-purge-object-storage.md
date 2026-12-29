# 0284 P4 PG4-06 按前缀列举、删除与中止上传

| 项目 | 内容 |
|---|---|
| 编号 | 0284 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [PG4-06](design/p4-purge.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

为注销清理提供有边界的对象操作，清理未完成分片。

### 1.2 范围

- 做：`pkg/oss` 的列举、批量删除、中止上传，既有身份 `iot-device`、`iot-alarm`、`iot-data-api` 的 `List` 权限，`iot-data-writer` 扩大到 `data/`。新身份的列举权限随建立它们的任务提交。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 PG4-06 为准。沿用现有模块依赖方向，以独立测试核对成功、失败与边界行为。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、alarm、data、对象存储 |
| API / proto | 不改变已有 RPC |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 现有 SeaweedFS 身份的前缀授权 |

### 1.5 风险与回滚

越权列举与部分失败会导致漏删或误删，校验授权边界和逐项错误。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

越权前缀返回 403，批量删除含错误项时返回失败，25 小时前未完成的分片被中止。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/oss/purge.go` | 提供带租户和目录边界的 `TenantPrefix`、`Bucket.ListPrefix`、`Bucket.DeleteObjects` 和 `Bucket.AbortUploads`，沿用 OSS 指标、追踪和错误映射 |
| 新增 | `pkg/oss/purge_test.go`、`pkg/oss/purge_integration_test.go`、本记录 | 覆盖跨租户校验、分页、批量部分失败、上传中止、越权与前缀 fuzz |
| 修改 | `pkg/oss/doc.go`、`pkg/oss/oss_integration_test.go` | 补充清理顺序和就绪检查适用范围，在同一组集成测试中加载真实启动脚本 |
| 修改 | `deploy/seaweedfs/start.sh`、`deploy/compose/smoke.sh` | 为设备文件和四个既有导出身份按服务路径授予列举权限，data-writer 可读写并列举全部 `data/` 对象。校验每个身份的授权路径、其他路径和整桶列举 |
| 修改 | `deploy/compose/.env.example`、`deploy/helm/starling/README.md`、`docs/ops/local-environment.md` | 同步身份授权范围和部署核对方法，只更新配置样例中的说明 |
| 删除 | 无 | 保留逐对象操作与已有上传流程 |

### 2.2 与计划的偏差

为避免测试夹具与部署授权漂移，集成测试改用 `deploy/seaweedfs/start.sh` 和每次随机生成的凭据。实测前缀授权不能执行整桶 `HeadBucket`，原有整桶检查改用 `iot-app` 对 `iot-edge` 的授权。设备、告警和数据服务使用各自身份核对导出桶及文件桶。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.72%。
- `go test -race -shuffle=on -count=1 -coverprofile=tmp/unit2.out ./pkg/oss` 通过。包覆盖率 98.1%，`go tool cover -func tmp/unit2.out` 显示 `purge.go` 所有函数覆盖率 100%。
- `go test -race -tags integration -shuffle=on -count=1 -coverprofile=tmp/integration2.out -v ./pkg/oss` 通过。SeaweedFS 4.52 的跨服务前缀返回 403。批量删除返回 HTTP 200 但含错误项时，调用返回失败并报告失败数，越权项仍存在。25 小时前和近期的未完成上传均被中止，其他目录和其他租户仍可续传。
- 用 `go test -race -tags integration -overlay=tmp/overlay.json -run '^TestPurgeScaleBoundary$' ./pkg/oss` 做一次性边界验证。1001 个对象按 1000 和 1 分页并删除，1001 个未完成上传跨页中止。再以 `-overlay=tmp/combined-scale.json` 同时叠加边界用例及 DO-2、OT-3 的共享库改动，运行全包集成测试通过。
- `go test -run='^$' -fuzz='^FuzzTenantPrefix$' -fuzztime=30s -parallel=2 ./pkg/oss` 通过，执行 184098 次。`golangci-lint run --allow-parallel-runners ./pkg/oss/...` 和 `go vet -tags=integration ./pkg/oss/...` 无告警。
- `npx --yes markdownlint-cli2@0.24.0` 和 `git diff --check` 通过。
- `bash -n deploy/compose/smoke.sh`、`sh -n deploy/seaweedfs/start.sh` 通过。独立 Compose 项目中运行 `init-buckets.sh` 和 `smoke.sh` 的 `check_s3`，七个桶和全部读写、列举正反例通过。验证结束后回收容器、网络和临时凭据。

### 2.4 遗留问题与后续事项

本任务仅提供按前缀操作和既有身份授权。租户注销编排在后续批次接入，停止写入后每批从首页重新列举并删除，列举为空后中止该前缀的未完成上传。新增的 command、ota、iam 身份及其权限随相应服务接入。
