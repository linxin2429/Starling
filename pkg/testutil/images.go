package testutil

// 集成测试使用的镜像（与 docs/0004 §3.5.1 A 中 compose 固定的版本一致）。
const (
	// PostgresImage 为 PostgreSQL 镜像。
	PostgresImage = "postgres:17.11"
	// ValkeyImage 为 Valkey 镜像。
	ValkeyImage = "valkey/valkey:8.1.11"
)
