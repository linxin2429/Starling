---
paths:
  - "services/connector/**"
  - "third_party/mochi-mqtt/**"
  - "test/spike/mqtt/**"
---

# MQTT 接入与 mochi fork

- QoS 1 上行在 `OnPublish` 返回 `ErrRejectPacket` 是正常路径，不要改成返回 nil。PUBACK 必须在 JetStream 确认之后由平台写出，提前返回会让设备以为数据已保存（ADR-0020）。
- 会话 epoch 只由 `services/connector/internal/data/registry/lua/claim.lua` 生成，不改用 `INCR`。它以 Valkey 时间为下限，Valkey 丢失数据后仍然递增。
- 排队等待期间不占用在途名额。积压的离线事件曾占满名额，使重连的 10 万台设备全部掉线（0225）。
- 写 Valkey 超时按结果未知处理并交给周期对账，不当作失败直接返回（0222）。
- 测试等到 SUBACK 才算上线完成。客户端收到 CONNACK 时，服务端可能还在复核会话注册表（0122、0171）。
- 修改 fork 时只做必要的补丁，并附上回归测试和 `third_party/mochi-mqtt/README.md` 中的补丁记录（DEP-50）。不格式化、不重构，否则难以与上游比较和移植。
