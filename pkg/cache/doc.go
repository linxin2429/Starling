// Package cache 提供平台统一的缓存基础库（ADR-0017）：
//
//   - Open：基于 go-redis v9 UniversalClient 的 Valkey 客户端，支持单节点、Cluster、Sentinel，
//     ACL 用户、TLS，接入 redisotel 追踪（不记录命令参数）、iot_cache_pool_* 指标与就绪检查；
//   - Local[K, V]：基于 otter v2 的进程内缓存，支持 TTL、GetOrLoad 去重加载（singleflight）、
//     NotFound 负缓存与 iot_cache_local_* 命中率指标。
//
// key 前缀按设计文档 §5.5 归属到各服务（如 connector 的 iot:sess:*），由 Valkey ACL 约束；
// 本库不自动添加前缀，调用方负责构造 key。
package cache
