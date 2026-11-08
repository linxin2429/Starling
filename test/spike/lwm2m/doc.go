// Package lwm2m 是技术验证②的 LwM2M 服务端原型：基于 plgd-dev/go-coap v3 自研注册接口与
// 设备管理操作，并与 Eclipse Leshan demo client 互通（结论见 docs/adr/0021-lwm2m-go-coap-verification.md）。
//
// 覆盖范围：
//   - 注册接口：Register / Update / Deregister，注册表按 lifetime 过期清理（时间由 pkg/clock 注入）；
//   - 设备管理：Read / Write（Replace 与 Partial Update）/ Execute / Discover / Write-Attributes / Observe（含取消）；
//   - 内容格式：Text、Opaque、CoRE Link Format、TLV、SenML JSON、SenML CBOR；
//   - 传输：CoAP over UDP 与 CoAP over DTLS 1.2（PSK，校验 PSK 身份与 endpoint 的绑定）。
//
// 本包只用于技术验证，不承诺 API 稳定；P6 落地 connector-coap 时，编解码迁移到 protocol/lwm2m，
// 会话与下行迁移到 connector 服务。依赖 Docker 的互通用例带 build tag spike，用 make spike-lwm2m 运行。
package lwm2m
