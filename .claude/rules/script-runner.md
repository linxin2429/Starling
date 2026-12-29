---
paths:
  - "services/script/**"
  - "pkg/scriptclient/**"
---

# 脚本执行

- 脚本调用只尝试一次，不使用 `pkg/grpcx` 的重试（LAY-43）。让进程崩溃的请求重试后，会把其他副本也拖垮。
- 受内存上限约束的用例用非 race 的静态程序在受限容器中运行，写法参考 `services/script/internal/data/executor/container_test.go`。race 检测本身占用的内存会使结论失真（ADR-0042）。
- 区分脚本自身超时和机器繁忙造成的超时。0185 中合规脚本被判超时，原因是子进程卡死和响应读取过晚。
