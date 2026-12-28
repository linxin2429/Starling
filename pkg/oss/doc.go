// Package oss 是平台访问 S3 兼容对象存储的唯一入口（ADR-0013），封装 aws-sdk-go-v2 的 s3 客户端。
//
// 用法：进程启动时 Open 一个 Client，按用途取得 bucket 句柄。仅具备整桶访问权限时注册 Checker，
// 按服务前缀授权的身份不能执行 HeadBucket。
//
//	client, err := oss.Open(cfg.OSS, oss.Deps{Registerer: reg})
//	edge, err := client.Bucket("iot-edge")
//	a.Health().Register(edge.Checker())
//
// 约定：
//
//   - 租户隔离：对象键以 {tenantId}/ 开头。单对象操作只接受 Key，Key 只能经 TenantKey 拼接或 CheckTenantKey
//     校验得到，因此读写与预签名之前必然校验过租户前缀（ADR-0013 约定 3）。
//   - 批量清理：TenantPrefix 要求租户及 1～3 个目录段。ListPrefix 每页最多 1000 键，DeleteObjects
//     发送前重新核对整批键的租户。删除时重复读取首页直至为空，再用 AbortUploads 中止前缀内未完成的上传。
//   - 预签名：使用 public_endpoint 签发，服务端读写使用 endpoint。PresignPut 把 Content-Length、Content-Type
//     与可选的 SHA-256、用户元数据签入 URL，客户端必须原样携带返回的头。PresignGetWithOptions 可指定
//     下载时的 Content-Disposition 和 Content-Type。预签名 URL 与对象键不写日志（LOG-50），
//     PresignedRequest 与 Key 实现 slog.LogValuer 脱敏。
//   - 内容核对：Head 返回整对象 SHA-256（无摘要时为空），GetRange 按准确偏移与长度读取至多 32 MiB。
//   - 分片上传：upload_id 与各分片的 Part 由调用方保存（例如长任务的检查点），可在新的客户端上续传、完成或中止。
//   - 错误：返回 *errorx.Error。对象或分片上传不存在为 NOT_FOUND（errors.Is(err, ErrNotFound)），
//     超过读取上限为 FAILED_PRECONDITION（ErrTooLarge），存储不可用与超时为 UNAVAILABLE，
//     调用方取消为 CANCELED，其余（含 bucket 不存在）为 INTERNAL。例外：Head 的响应没有错误码，
//     bucket 不存在时同样返回 NOT_FOUND，这种部署问题由 Checker（HeadBucket 的 404 为 INTERNAL）暴露。
//   - 可观测性：iot_oss_requests_total{op,result}、iot_oss_request_duration_seconds{op}；每个操作一个 span，
//     属性只含 bucket 与操作名。
package oss
