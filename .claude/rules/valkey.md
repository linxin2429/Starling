---
paths:
  - "pkg/cache/**"
  - "pkg/latest/**"
  - "pkg/session/**"
  - "pkg/ratelimit/**"
  - "services/**/*.lua"
  - "services/apigw/internal/data/**"
  - "services/connector/internal/data/**"
  - "services/processor/internal/data/**"
---

# Valkey

- 新的 key 前缀同步加入 `deploy/valkey/start.sh` 的 ACL。`SCAN`、`KEYS` 对业务账号禁用，按确定的 key 访问。
- 一个脚本或一次多 key 操作涉及的 key 使用同一个 hash tag（ADR-0017），生产约定为 Cluster。
- 公共的 `StartValkey` 是没有 ACL 的单节点，上面两类错误测不出来。涉及新前缀或多 key 操作时，参考 `services/connector/internal/data/registry/registry_integration_test.go` 的 `openRegistry`，在启用 ACL 和 Cluster 的容器中测试。
- 流水线中的 `EvalSha` 不会在脚本缺失时自动改用 `Eval`，要对未执行的命令重新提交，写法参考 `pkg/latest/writer.go`。
- 写操作超时表示结果未知，可能已经生效。非幂等脚本实现 `NoRetry` 禁止自动重试，再由对账清理残留（0222），写法参考 `services/connector/internal/data/registry/session.go`。
- 等待连接的时限要明显短于整个操作的时限。排队用完时限后，命令一发出就超时，连接随之重建，过载时会越来越慢（0209）。
- Lua 写出大整数时用 `string.format('%.0f', n)`，否则可能变成科学计数法。
