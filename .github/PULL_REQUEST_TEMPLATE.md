<!--
PR 标题即 squash 提交的 header，只用英文：<type>(<scope>): <English description>
squash 提交的正文写明背景、改动、影响与验证，并用 Refs: 引用改动记录。
详见 docs/standards/git-workflow.md 第 4、8 节。
-->

## 变更说明

<!-- 做了什么、为什么做；破坏性变更在标题加 !，并在此说明迁移方式 -->

## 关联

- 改动记录：`docs/NNNN-xxx.md`
- ADR：<!-- ADR-xxxx，或填「无」 -->
- 设计文档 / Issue：<!-- 章节或 #编号，或填「无」 -->

## 测试证据

<!-- 实际执行的命令与结果摘要 -->

- [ ] `make ci`（lint、docs-lint、test、cover-check、cover-diff、secrets）
- [ ] `make test-integration`（改动数据访问、`pkg` 基础设施包或消息处理时必填）
- [ ] `make lint-breaking`（改动 proto 时必填）
- [ ] e2e（e2e 环境就绪后，按影响范围填写）

```text
在此粘贴关键输出
```

## 风险与回滚

- 影响面：<!-- 服务、API、数据库、事件契约、配置、部署 -->
- 回滚步骤：<!-- revert 即可，或需要的额外操作 -->
- 数据库迁移：<!-- 无 / 只前滚且兼容 N-1 -->

## 检查清单

- [ ] 改动记录已新增，「实际改动」已补全，状态为「已完成」
- [ ] 新增或修改的代码有测试，变更行覆盖率 ≥ 80%；缺陷修复附带回归测试
- [ ] 受影响的设计文档、规范、runbook、CHANGELOG `[Unreleased]` 已同步，图使用 Mermaid
- [ ] 新增第三方依赖已在改动记录中写明理由、许可证与维护状态
- [ ] 没有提交密钥、二进制和本地配置
- [ ] 满足[完成定义](../docs/standards/definition-of-done.md)中对应级别的要求
