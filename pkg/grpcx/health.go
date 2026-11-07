package grpcx

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/dengxinlin/iot-platform/pkg/health"
)

// healthServer 实现 grpc.health.v1，状态取自进程就绪检查（供 K8s gRPC 探针与客户端健康检查使用）。
type healthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	reg *health.Registry
}

func (h *healthServer) status(ctx context.Context) grpc_health_v1.HealthCheckResponse_ServingStatus {
	if h.reg.Readiness(ctx).Up() {
		return grpc_health_v1.HealthCheckResponse_SERVING
	}
	return grpc_health_v1.HealthCheckResponse_NOT_SERVING
}

// Check 返回整体就绪状态（service 字段被忽略，平台按进程粒度上报）。
func (h *healthServer) Check(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest,
) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{Status: h.status(ctx)}, nil
}

// Watch 在状态变化时推送最新状态，每 5 秒检查一次。
func (h *healthServer) Watch(_ *grpc_health_v1.HealthCheckRequest, stream grpc_health_v1.Health_WatchServer) error {
	ctx := stream.Context()
	last := grpc_health_v1.HealthCheckResponse_UNKNOWN
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		if cur := h.status(ctx); cur != last {
			if err := stream.Send(&grpc_health_v1.HealthCheckResponse{Status: cur}); err != nil {
				return status.Error(codes.Canceled, "健康状态推送中断")
			}
			last = cur
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
