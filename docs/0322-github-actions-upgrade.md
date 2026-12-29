# 0322 升级 GitHub Actions

| 项目 | 内容 |
|---|---|
| 编号 | 0322 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | Dependabot #14，[依赖管理规范](standards/dependency-management.md) DEP-45 |

## 一、计划

### 1.1 背景与目标

合入 Dependabot 对四个 action 的升级。该 PR 只因缺少改动记录未通过检查。

### 1.2 范围

仅工作流引用的 action 版本，不改作业内容。

### 1.3 方案要点

| action | 版本 | 核对结论 |
|---|---|---|
| `actions/setup-go` | 7.0.0 → 7.1.0 | 维护性修复 |
| `actions/setup-node` | 7.1.0 → 7.2.0 | 避免清单请求触发 API 限流，解析别名时排除预发布版 |
| `anchore/sbom-action` | 0.24.3 → 0.24.4 | 更新依赖，修复 12 个漏洞 |
| `sigstore/cosign-installer` | 4.1.3 → 4.1.4 | 维护性更新 |

均按提交 SHA 固定，用 `git ls-remote` 核对了每个 SHA 与标签对应。

### 1.4 影响面

只影响 GitHub Actions 的作业，不影响服务、接口、数据和部署。

### 1.5 风险与回滚

`release.yml` 使用的 sbom-action 和 cosign-installer 只在发布时运行，PR 检查覆盖不到。撤回本提交即可恢复。

### 1.6 验证方式

执行 actionlint、完整 `make ci` 和 PR 的 GitHub CI。

## 二、实际改动

### 2.1 变更文件

修改 `.github/workflows/` 下的 `ci.yml`、`p1-e2e.yml` 和 `release.yml`。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

actionlint 与完整 `make ci` 通过。sbom-action 与 cosign-installer 的新版本尚未在发布流程中运行。

### 2.4 遗留问题与后续事项

下次发布时核对 SBOM 与签名步骤。
