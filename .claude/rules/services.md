---
paths:
  - "services/*/internal/biz/**"
  - "services/*/internal/service/**"
  - "services/*/server/**"
  - "pkg/grpcx/**"
---

# 领域层与传输层

- 一次操作只读一次时钟。biz 已经取了时刻就传给 data 使用，两处各读一次会使返回值与随后查询的结果相差几毫秒，被误判为内容已修改（0253）。
- gRPC 客户端默认在 `UNAVAILABLE` 时最多尝试 3 次。有副作用又没有幂等键的调用把 `MaxAttempts` 设为 1（LAY-44）。
- 新增 reason 时同时补领域错误和英文消息（ERR-20、ERR-42），漏了英文消息时，英文客户端会收到中文。用遍历枚举全部取值的测试核对，写法参考 `services/ota/internal/service/errors_test.go`。
- 缺少权限和跨租户访问的用例要在各服务中编写。`test/internal/p3routes` 的自动矩阵只覆盖 rule、alarm、notify 和 data 部分服务的对外接口。
