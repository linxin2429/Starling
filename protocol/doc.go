// Package protocol 是设备协议相关的轻量共享库，供云端服务、边缘 agent 与设备 SDK 复用，只依赖标准库，禁止引入重型依赖。
//
// 子包：tsl（物模型结构、规范 TSL JSON、发布台账与存储规划）、tsl/tsltest（tsl 的测试辅助）、
// topic（Topic 名称规则与自定义 Topic 类校验）。
package protocol
