// Package aip 提供 service 层按 Google AIP 处理请求的公共辅助：
//
//   - update_mask 的校验与规范化（ResolveMask、ResolveLeafMask、MaskHas，AIP-134、API-41）；
//   - etag 与乐观锁（Etag、ExpectedRevision，API-40～API-42）；
//   - 资源名解析（ParseID、ParseName、ParseChildName，格式非法按「不存在」处理）；
//   - 「领域对象 → API 表示（proto）」的编码注册表 Codec（审计前后值、事件载荷）。
//
// 本包依赖 protobuf 与 gRPC metadata，只能在 service / server 层使用，biz 禁止引用（LAY-22，depguard）。
// biz 可引用的列表类型与 filter / order_by 解析在 pkg/listing。
package aip
