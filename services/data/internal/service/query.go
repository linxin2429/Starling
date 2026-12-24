package service

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// QueryService 提供属性、流水与链路查询的传输适配，入口鉴权由 gRPC 拦截器统一完成。
type QueryService struct {
	datav1.UnimplementedPropertyServiceServer
	datav1.UnimplementedDeviceLogServiceServer
	datav1.UnimplementedMessageTraceServiceServer
	data      *query.Service
	options   QueryOptions
	raw, logs *pagination.Codec
}

// QueryOptions 定义鉴权之后的总时限、分页密钥与请求结果统计。
type QueryOptions struct {
	Timeout          time.Duration
	Key, PreviousKey string
	Observe          func(context.Context, string, string, time.Duration)
}

// NewQueryService 以原始记录和设备流水各自的分页阈值初始化查询服务。
func NewQueryService(data *query.Service, opts QueryOptions) (*QueryService, error) {
	raw, err := pagination.NewPager(opts.Key, opts.PreviousKey, pagination.WithPageSizeLimits(100, 1000))
	if err != nil {
		return nil, err
	}
	logs, err := pagination.NewPager(opts.Key, opts.PreviousKey, pagination.WithPageSizeLimits(20, 200))
	if err != nil {
		return nil, err
	}
	return &QueryService{data: data, options: opts, raw: raw.Codec(), logs: logs.Codec()}, nil
}

func (s *QueryService) run[T proto.Message](ctx context.Context, kind string,
	fn func(context.Context, query.Actor) (T, string, error),
) (T, error) {
	start := s.data.Clock.Now()
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	ctx, span := otel.Tracer("data.query").Start(ctx, "data.query."+kind)
	defer span.End()
	actor, err := query.Caller(ctx)
	var out T
	var result string
	if err == nil {
		out, result, err = fn(ctx, actor)
	}
	if err == nil && (kind == "latest" || kind == "aggregate" || kind == "message_trace") &&
		proto.Size(out) > s.data.MaxBytes {
		err = s.data.ResponseTooLarge()
	}
	if s.options.Observe != nil {
		s.options.Observe(ctx, kind, queryOutcome(result, err), s.data.Clock.Since(start))
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func queryOutcome(result string, err error) string {
	switch {
	case err == nil && result != "":
		return result
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded), errorx.IsCode(err, errorx.CodeDeadlineExceeded):
		return "timeout"
	case errors.Is(err, biz.ErrRateLimited), errors.Is(err, biz.ErrPermissionDenied),
		errorx.IsCode(err, errorx.CodeResourceExhausted), errorx.IsCode(err, errorx.CodeInvalidArgument):
		return "rejected"
	default:
		return "error"
	}
}

func queryID(name, prefix, suffix string) (uuid.UUID, error) {
	raw, ok := strings.CutPrefix(name, prefix)
	value, end := strings.CutSuffix(raw, suffix)
	id, err := idgen.Parse(value)
	if !ok || !end || err != nil || id.String() != value || id == uuid.Nil {
		return uuid.Nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "无效的资源名")
	}
	return id, nil
}

func queryDevices(names []string, suffix string) ([]uuid.UUID, error) {
	ids := make([]uuid.UUID, len(names))
	for i, name := range names {
		id, err := queryID(name, "devices/", suffix)
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return ids, nil
}
