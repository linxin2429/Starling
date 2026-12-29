---
paths:
  - "test/e2e/**"
  - "test/load/**"
  - "test/chaos/**"
  - "test/interop/**"
  - "apps/simulator/**"
---

# 端到端、压测与故障演练

- 缺少环境变量时用例会跳过，`go test` 仍然返回成功。新增 `requireEnv` 的变量时，同时在 Makefile 的 `e2e` 目标中导出，并用 `scripts/check-e2e-results.sh` 核对没有跳过。
- 压测和故障用例在没有设置 `IOT_TEST_SUITE` 时跳过（TEST-46）。看到 `ok` 不代表执行过，要看用例输出。
- 会留下永久状态的用例放在最后单独执行，参考 `test/e2e/run.sh`。
- 期望值独立构造，夹具使用线上实际的消息形态。0264 的夹具带了线上没有的单位，掩盖了误报缺陷。
