// Package gb28181 是 P0 技术验证③的原型代码：用 sipgo 实现 GB28181 信令（注册与摘要认证、心跳、
// 目录查询、INVITE 点播），用 ZLMediaKit 完成 PS 流的收发。
//
// 包内组件：
//   - Platform：平台侧 SIP 服务（相当于后续 video-sip 的最小原型），负责注册鉴权、心跳、目录聚合与点播编排；
//   - Device：模拟设备（Go SIP UA），收到 INVITE 后通过 MediaSender 推送 PS 流；
//   - ZLMClient：ZLMediaKit HTTP API 客户端，平台侧用于 openRtpServer，设备侧用于 startSendRtp；
//   - MANSCDP（GB2312 编解码）、SDP（含 y= 字段）、SSRC、摘要认证、HTTP-FLV 校验等协议工具。
//
// 端到端验证位于 build tag 为 spike 的测试中，通过 make spike-gb28181 运行，
// 结论记录在 docs/adr/0022-gb28181-sipgo-zlm-verification.md。
// 本包只用于技术验证，不被任何服务引用；正式实现将在 P9 的 video 服务与 protocol/gb28181 中完成。
package gb28181
