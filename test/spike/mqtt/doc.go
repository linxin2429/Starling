// Package mqttspike 是技术验证①的接入节点原型（docs/0017、ADR-0020）：在 mochi-mqtt v2.7.9 之上验证
//
//   - QoS1 / QoS2 上行的提交点：OnPublish 钩子把上行信封写入 JetStream UPLINK，收到 PubAck 后才回
//     PUBACK / PUBREC（ADR-0008），并比较四种提交方式（none / nowait / sync / pipelined）的吞吐与延迟；
//   - JetStream 不可用时的失败策略（协议规范 4.8 节的 nack，以及用于对照的 withhold）与 Nats-Msg-Id 去重；
//   - 跨节点会话接管：Valkey 会话注册表（INCR 生成 epoch、Lua CAS 写入与删除）、经 iot.node.{node}.ctl
//     传递的踢线指令、本地会话表与周期对账；
//   - QoS1 下行的「已送达」回执（OnQosPublish 记录报文标识符、OnQosComplete 产生回执），以及 mochi
//     入站 / 出站报文标识符共用 inflight 表导致的回执丢失与发送配额泄漏（可选的钩子规避）。
//
// 本包只用于技术验证，不是生产实现：认证为格式校验占位（ClientId 与 Username 均为 {pk}.{dn}），
// 租户、产品与设备 ID 由 pk / dn 确定性派生；生产实现见 P2 connector-mqtt。
// 依赖 Docker 的验证用例与基准带 build tag spike（make spike-mqtt），其余单元测试随 make test 运行。
package mqttspike
