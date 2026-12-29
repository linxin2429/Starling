# 0289 校验对象清理的列举结果与逐项删除回执

| 项目 | 内容 |
|---|---|
| 编号 | 0289 |
| 日期 | 2026-12-29 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [PG4-06](design/p4-purge.md)、[对象清理](0284-p4-purge-object-storage.md)、[ADR-0037](adr/0037-self-hosted-object-storage.md) |

## 一、计划

### 1.1 背景与目标

清理方按前缀反复删除首页，列举为空后中止未完成上传。HTTP 200 的空响应或 HTML 页面可能被 SDK 解析成零值，导致清理方提前判定完成。只有收到可核实的结果才应返回成功。

### 1.2 范围

- 做：核对 `pkg/oss` 的对象页、未完成上传页和批量删除结果，增加回归测试。
- 不做：修改租户注销编排、访问策略、公开方法签名或依赖。

### 1.3 方案要点

先复现异常应答，核实 SeaweedFS 4.52 的分页与删除响应。检查列举结果的分页标志和请求前缀，保留整页校验。批量删除请求逐项返回结果，发现失败项、遗漏或错误确认时返回错误，避免错误信息包含对象键。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 使用 `pkg/oss` 的清理任务遇到异常响应时停止并报告失败 |
| API / proto | 无签名或协议变更 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

列举字段和逐项结果必须兼容真实网关，包括重复删除已不存在的键。必要时先暂停清理，再回退本次校验，恢复后重新核对受影响前缀。

### 1.6 验证方式

用 HTTP 测试服务重现错误并验证拒绝不完整的应答。运行 `pkg/oss` 的竞态检测、SeaweedFS 集成测试、静态检查和文档检查，覆盖分页、部分失败、授权与重试。全仓门禁由批次集成时统一执行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | 本记录 | 说明异常应答可能导致漏删的条件与验证结果 |
| 修改 | `pkg/oss/purge.go` | 两类列表检查桶名、前缀、分页标志与续页信息，对象页另核对数量。批量删除保留逐项错误计数，开启成功回执并按键及出现次数核对，允许乱序 |
| 修改 | `pkg/oss/multipart.go` | 中止分片上传只接受 HTTP 204 成功响应，保留原有错误映射 |
| 修改 | `pkg/oss/purge_test.go`、`pkg/oss/purge_integration_test.go` | 覆盖缺失或错误的应答、乱序确认、重复键和重试 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

复现时发现，最后一页的单个中止请求遇到 HTTP 200 空响应或 HTML 也会被认定成功。实测 SeaweedFS 4.52 中止成功返回 204，因此在共用的 `AbortMultipartUpload` 中校验状态。device、data、alarm 的单项中止同样受此约束。批量删除每批仍只发一个请求，响应增加每项已删除键，单批最多 1000 项。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，累计变更行覆盖率 99.80%。已先运行 `GOMAXPROCS=5 make test-integration IT_MODULE_DIRS="$PWD/pkg"`，合并共享库集成覆盖率。
- 修复前运行 `go test -race -run '^TestPurgeRejectsInvalidResponses$' -count=1 ./pkg/oss`，复现两种 HTTP 200 异常响应都被对象列举、上传列举和批量删除当作成功。扩大用例后也复现了单项中止误判。
- `go test -race -shuffle=on -count=1 -coverprofile=tmp/unit.out ./pkg/oss` 通过。包语句覆盖率 98.9%，`go tool cover -func=tmp/unit.out` 显示 `purge.go` 各函数和 `AbortMultipartUpload` 均为 100%。
- `go test -race -tags integration -shuffle=on -count=1 -coverprofile=tmp/integration.out -v ./pkg/oss` 通过。SeaweedFS 4.52 覆盖跨页、空页、重复键、重试、部分失败、上传中止和前缀授权。另用 `-overlay=tmp/scale.json` 临时验证 1001 个对象按 1000 和 1 分页删除后列举为空，1001 个上传跨页中止，首尾与分页边界的上传均不可续传。
- `golangci-lint run --allow-parallel-runners ./pkg/oss/...`、`go vet -tags=integration ./pkg/oss/...`、`gofumpt -l`、`npx --yes markdownlint-cli2@0.24.0` 与 `git diff --check` 通过。

### 2.4 遗留问题与后续事项

按 ADR-0037 在 SeaweedFS 上验证，实测版本为 4.52。未验证其他 S3 实现。
