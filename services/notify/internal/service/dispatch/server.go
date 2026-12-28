package dispatch

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Server 嵌入通知内部服务。认证拦截器校验签名与权限，本层仍拒绝被其他签发者代理的服务身份。
type Server struct{ ledger biz.Ledger }

// NewServer 创建固定四方法的派发端口。没有供北向用户提交回证的入口。
func NewServer(ledger biz.Ledger) *Server { return &Server{ledger: ledger} }

func authenticate(ctx context.Context) error {
	p, ok := principal.From(ctx)
	if !ok || !p.IsService() || p.ID != "notify-egress" || p.IssuedBy != p.ID || p.TenantID != "" {
		return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "只允许通知隔离出口调用")
	}
	return nil
}

func invalid() error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "派发请求不合规")
}

func safe(err error) error {
	e := errorx.From(err)
	return errorx.New(e.Code(), e.Reason(), "派发请求未完成")
}

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func operation(op v1.DispatchOperation) biz.Operation {
	return biz.Operation(strings.TrimPrefix(op.String(), "DISPATCH_OPERATION_"))
}

func result(r v1.DispatchResult) biz.Result {
	return biz.Result(strings.TrimPrefix(r.String(), "DISPATCH_RESULT_"))
}

func protoOp(op biz.Operation) v1.DispatchOperation {
	return v1.DispatchOperation(v1.DispatchOperation_value["DISPATCH_OPERATION_"+string(op)])
}

func protoChannel(c biz.Channel) v1.ChannelType {
	return v1.ChannelType(v1.ChannelType_value["CHANNEL_TYPE_"+string(c)])
}

func protoResult(r biz.Result) v1.DispatchResult {
	return v1.DispatchResult(v1.DispatchResult_value["DISPATCH_RESULT_"+string(r)])
}

// 非重试调用可省略请求键，从该槽的一次性随机证明派生不泄露证明的稳定键。
func requestID(id string, nonce []byte) string {
	if id != "" {
		return id
	}
	sum := sha256.Sum256(nonce)
	u := uuid.UUID(sum[:16])
	u[6] = u[6]&0x0f | 0x40
	u[8] = u[8]&0x3f | 0x80
	return u.String()
}

// GetDispatchOffer 返回已挑选的一项短时提示，空响应表示本副本暂时无可用工作。
func (s *Server) GetDispatchOffer(ctx context.Context, _ *v1.GetDispatchOfferRequest) (
	*v1.GetDispatchOfferResponse, error,
) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	o, err := s.ledger.Offer(ctx)
	if err != nil {
		return nil, safe(err)
	}
	return &v1.GetDispatchOfferResponse{
		TenantId: o.TenantID, JobId: o.JobID, Generation: o.Generation, OfferExpireTime: stamp(o.ExpireTime),
		Operation: protoOp(o.Operation), ChannelType: protoChannel(o.Channel), TargetKey: o.TargetKey,
	}, nil
}

// ArmDispatch 绑定代次、证明摘要和一次性许可。调用者不能改写业务参数。
func (s *Server) ArmDispatch(ctx context.Context, r *v1.ArmDispatchRequest) (*v1.ArmDispatchResponse, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	if r.GetOfferExpireTime().CheckValid() != nil {
		return nil, invalid()
	}
	c := biz.Claim{
		Lease: biz.Lease{
			TenantID: r.GetTenantId(), JobID: r.GetJobId(), Generation: r.GetGeneration(),
			ExpireTime: r.GetOfferExpireTime().AsTime(),
		},
		ProofHash: r.GetProofHash(), RequestID: requestID(r.GetRequestId(), r.GetProofHash()),
	}
	if err := c.Check(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	g, err := s.ledger.Arm(ctx, c)
	if err != nil {
		return nil, safe(err)
	}
	return &v1.ArmDispatchResponse{AttemptId: g.AttemptID, StartBefore: stamp(g.StartBefore)}, nil
}

// GetDispatchMaterial 在时限内一次性交付必要的字段，不输出回证密钥和审核数据。
func (s *Server) GetDispatchMaterial(ctx context.Context, r *v1.GetDispatchMaterialRequest) (
	*v1.GetDispatchMaterialResponse, error,
) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	t := biz.Token{TenantID: r.GetTenantId(), AttemptID: r.GetAttemptId(), Proof: r.GetProof()}
	if err := t.Check(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	m, err := s.ledger.Material(ctx, t)
	if err != nil {
		return nil, safe(err)
	}
	if len(m.Endpoint.ReceiptKey) > 0 || m.TenantID != t.TenantID || m.AttemptID != t.AttemptID {
		return nil, invalid()
	}
	payload, err := biz.Encode(m)
	if err != nil {
		return nil, err
	}
	return &v1.GetDispatchMaterialResponse{
		ChannelType: protoChannel(m.Channel), Operation: protoOp(m.Operation), Material: payload,
	}, nil
}

// ReportDispatch 仅接受一次授权尝试的固定观测，关闭时间错误或跨操作的报告。
func (s *Server) ReportDispatch(ctx context.Context, r *v1.ReportDispatchRequest) (
	*v1.ReportDispatchResponse, error,
) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	if r.GetObservedTime().CheckValid() != nil || len(r.GetEvidence()) > 32768 {
		return nil, invalid()
	}
	x := biz.Report{
		Token:     biz.Token{TenantID: r.GetTenantId(), AttemptID: r.GetAttemptId(), Proof: r.GetProof()},
		RequestID: requestID(r.GetRequestId(), r.GetProof()), Operation: operation(r.GetOperation()),
		Observation: biz.Observation{Result: result(r.GetResult()), ObservedAt: r.GetObservedTime().AsTime()},
	}
	if at := r.GetStartTime(); at != nil {
		if at.CheckValid() != nil {
			return nil, invalid()
		}
		x.StartedAt = at.AsTime()
	}
	if err := biz.Decode(r.GetEvidence(), &x.Evidence); err != nil {
		return nil, err
	}
	if err := x.Check(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	out, err := s.ledger.Report(ctx, x)
	if err != nil {
		return nil, safe(err)
	}
	return &v1.ReportDispatchResponse{Result: protoResult(out.Result), Disputed: out.Disputed}, nil
}
