// Package protocol 是设备协议相关的轻量共享库，供云端服务、边缘 agent 与设备 SDK 复用，只依赖标准库，禁止引入重型依赖。
//
// 子包：tsl（物模型结构、规范 TSL JSON、发布台账与存储规划）、tsl/tsltest（tsl 的测试辅助）、
// topic（Topic 名称规则与自定义 Topic 类校验）、identity（productKey、deviceName 与 ClientId 规则）、
// tag（设备标签规则）、dsl（设备检索 DSL 的解析、校验与规范输出，以及固件版本序）、
// alink（报文与设备错误码）、devicesign（设备签名与口令）、chunk（分片下载）、ota（升级参数与固件验签）。
package protocol
