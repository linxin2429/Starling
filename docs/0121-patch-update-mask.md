# 0121 PATCH 的更新掩码只取自查询参数

| 项目 | 内容 |
|---|---|
| 编号 | 0121 |
| 日期 | 2026-12-24 |
| 阶段 | P1 缺陷修复 |
| 状态 | 已完成 |
| 关联 | [API 规范](standards/api-design.md) API-31；[apigw 设计](design/apigw.md)第 8.1 节（规则随 [0119](0119-p1-services-p2-tasks.md) 写入） |

## 一、计划

### 1.1 背景与目标

API-31 规定省略 `update_mask` 时只更新请求中有值的字段，iam、product、device 的服务都按此实现。但 grpc-gateway 默认在省略查询参数 `updateMask` 时从请求体推断掩码，后端收到的总是显式掩码，结果是：

- 请求体带 `etag` 或只读字段时，这些字段进入掩码，后端返回 `INVALID_ARGUMENT`，客户端不能在 PATCH 中使用 etag；
- 请求体中的零值字段（如 `"description": ""`、`false`）被当作要更新的字段，会清空已有的值。

目标是使 REST 的行为与 API-31 一致。

### 1.2 范围

- 做：关闭 grpc-gateway 的掩码推断并重新生成代码；增加覆盖全部 PATCH 接口的回归测试；在 API-31 中写明 REST 掩码的来源。
- 不做：不改变各服务解析掩码的实现。

### 1.3 方案要点

`api/buf.gen.yaml` 为 `protoc-gen-grpc-gateway` 与 `protoc-gen-openapiv2` 设置 `allow_patch_feature=false`。前者使生成的 handler 不再推断掩码，后者使接口文档为每个 PATCH 接口列出查询参数 `updateMask`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 只影响 apigw 加载的生成 handler；iam、product、device 已开放的 13 个 PATCH 接口，以及 apigw 尚未登记的 `UpdateScriptDraft` |
| API / proto | proto 不变。REST 省略 `updateMask` 时，零值字段不再被写入；要清空字段须显式列出，如 `?updateMask=description` |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

依赖「省略掩码也能清空字段」的客户端会发现字段没有变化。现有 e2e 用例都显式传 `updateMask`，仓库内没有这样的使用方。回滚只需撤销本次提交。

### 1.6 验证方式

回归测试在修改前失败、修改后通过；`make check-generated`、`make lint-breaking`、`make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0121-patch-update-mask.md` | 本记录 |
| 修改 | `api/buf.gen.yaml` | 两个插件设置 `allow_patch_feature=false` |
| 修改 | `api/gen/go/iot/{device,iam,product}/v1/*.pb.gw.go`、`api/gen/openapi/iot/{device,iam,product}/v1/*.swagger.json` | 由 `make proto` 生成 |
| 修改 | `services/apigw/server/backends_test.go` | `TestPatchMaskOnlyFromQuery`：对每个 PATCH 接口核对后端收到的掩码；后端替身记录并解码请求 |
| 修改 | `docs/standards/api-design.md` | API-31 写明 REST 掩码的来源 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `TestPatchMaskOnlyFromQuery`：重新生成之前失败，后端收到掩码 `etag`；重新生成之后通过。
- `make lint-breaking`、`make check-generated`：通过。
- `make ci`：2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描。

### 2.4 遗留问题与后续事项

product 的 e2e 在解析脚本实现时增加「不带 `updateMask`」与「请求体带 `etag`」两个用例（product 设计第 17 节，PS-4）。
