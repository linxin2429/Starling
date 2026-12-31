package testutil

// 集成测试使用的镜像（与 docs/0004 §3.5.1 A 中 compose 固定的版本一致）。
const (
	// ServiceRuntimeImage 是服务发布镜像的运行时基线（须与 deploy/docker/Dockerfile 的 RUNTIME_IMAGE 一致）。
	ServiceRuntimeImage = "gcr.io/distroless/static-debian13:nonroot@" +
		"sha256:25ac8f0c3b2334a9eb05452266bd4697864a8c8ef0ef71e5e6480d7f92868329"
	// PostgresImage 为 PostgreSQL 镜像。
	PostgresImage = "postgres:17.11"
	// PgBouncerImage 为 PgBouncer 镜像（与 PG-67 事务池集成测试一致）。
	PgBouncerImage = "edoburu/pgbouncer:v1.24.1-p1"
	// ValkeyImage 为 Valkey 镜像。
	ValkeyImage = "valkey/valkey:8.1.11"
	// NATSImage 为 NATS 镜像（JetStream 由启动参数 -js 开启）。
	NATSImage = "nats:2.15.4"
	// OpenBaoImage 为 OpenBao 镜像，集成测试以开发模式（-dev）运行，用于 Transit KMS。
	OpenBaoImage = "openbao/openbao:2.7.2"
	// TDengineImage 为 TDengine 镜像（TD-02：固定到补丁版本，禁止 latest），集成测试与技术验证④共用。
	TDengineImage = "tdengine/tsdb:3.4.3.9"
	// SeaweedFSImage 为 SeaweedFS 镜像（S3 兼容对象存储，只用于开发与测试，ADR-0013 约定 8）。
	SeaweedFSImage = "chrislusf/seaweedfs:4.52"
	// PrometheusImage 为告警和抓取验证使用的 Prometheus 镜像，含 promtool。
	PrometheusImage = "prom/prometheus:v3.16.0"
	// BusyBoxImage 是网络探针镜像，与部署中的探针版本一致。
	BusyBoxImage = "busybox:1.38.0-musl"
)
