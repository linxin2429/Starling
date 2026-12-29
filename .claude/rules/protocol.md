---
paths:
  - "protocol/**"
  - "sdk/device-go/**"
  - "docs/protocol/**"
---

# 设备协议与 SDK

- `protocol` 只依赖标准库。它也运行在设备和边缘侧，而架构检查只核对本地模块，引入第三方库不会报错。
- 物模型的 golden 文件冻结了规范输出。新增字段时只新增文件，不用 `-update` 覆盖已有文件，否则已发布的物模型摘要会改变。
- 设备需要区分的错误同时登记到 `docs/protocol/device-protocol-v1.md` 的错误码表和 `protocol/alink/code.go`。两处都漏时不会报错，设备只能收到笼统的错误码。
- 修改协议文档时，在附录 B 登记修订记录。
- `ParseReply` 接受空的 `id`，处理设备应答的一方要自行拒绝（0114）。
