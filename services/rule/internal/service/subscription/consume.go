package subscription

import (
	"context"
	"net/netip"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

const maxOutput = 1 << 20

// IssueSubscriptionGroupTicket 只绑定由受信网关还原的来源地址。
func (s *Service) IssueSubscriptionGroupTicket(ctx context.Context, r *v1.IssueSubscriptionGroupTicketRequest) (
	*v1.IssueSubscriptionGroupTicketResponse, error,
) {
	c, err := change(ctx, "issue_ticket", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	client := grpcx.ClientInfoFrom(ctx)
	addr, err := netip.ParseAddr(client.IP)
	if !client.Trusted || err != nil || addr.Zone() != "" {
		return nil, biz.ErrDenied
	}
	reply, err := s.Domain.Issue(ctx, c, addr.Unmap().String())
	if err != nil {
		return nil, err
	}
	return &v1.IssueSubscriptionGroupTicketResponse{
		Ticket: reply.Ticket, GroupRevision: reply.View.Group.ACL, ExpireTime: stamp(reply.Expires),
	}, nil
}

// PullSubscriptionMessages 最多等待两秒，限制序列化后的响应大小并最终核实交付许可。
func (s *Service) PullSubscriptionMessages(ctx context.Context, r *v1.PullSubscriptionMessagesRequest) (
	*v1.PullSubscriptionMessagesResponse, error,
) {
	c, err := change(ctx, "pull", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	output, permit, err := s.pull(ctx, c, &v1.ClientFrame_Pull{
		MaxMessages: r.GetMaxMessages(), WaitDuration: r.GetWaitDuration(),
	}, false)
	if err != nil {
		return nil, err
	}
	wire, err := protojson.Marshal(output)
	if err != nil || len(wire) > maxOutput || !s.Domain.Writable(permit) ||
		(len(output.GetMessages()) > 0 && !s.Domain.CanSend(ctx, permit)) {
		return nil, biz.ErrUnknown
	}
	return output, nil
}

func (s *Service) pull(ctx context.Context, c biz.Command, r *v1.ClientFrame_Pull, ws bool) (
	*v1.PullSubscriptionMessagesResponse, biz.Permit, error,
) {
	if err := fingerprint(&c, r); err != nil {
		return nil, biz.Permit{}, err
	}
	b, p, err := s.Domain.Pull(ctx, c, int(r.GetMaxMessages()), r.GetWaitDuration().AsDuration(), ws)
	if err != nil {
		return nil, biz.Permit{}, err
	}
	stateCode := v1.PullSubscriptionMessagesResponse_State_value["STATE_"+b.State]
	out := &v1.PullSubscriptionMessagesResponse{
		Generation: b.Generation, Committed: b.Committed, Tail: b.Tail, EarliestAvailable: b.Earliest,
		State: v1.PullSubscriptionMessagesResponse_State(stateCode),
		Gap:   outputGap(b.Gap),
	}
	if b.RetryAfter > 0 {
		out.RetryAfter = durationpb.New(b.RetryAfter)
	}
	for i := range b.Messages {
		m := &b.Messages[i]
		out.Messages = append(out.Messages, &v1.SubscriptionDelivery{
			MessageId: m.MessageID, Position: m.Position,
			EventTime: stamp(m.EventTime), PublishTime: stamp(m.PublishTime),
			SchemaRevision: m.Schema, ContentType: m.ContentType, Payload: m.Payload, DeliveryCount: m.Count,
			LeaseExpireTime: stamp(m.Until), ReceiptToken: m.Token,
		})
	}
	return out, p, nil
}

// AckSubscriptionMessages 逐项确认回执，只推进连续前缀。
func (s *Service) AckSubscriptionMessages(ctx context.Context, r *v1.AckSubscriptionMessagesRequest) (
	*v1.SubscriptionReceiptBatch, error,
) {
	c, err := change(ctx, "ack", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	out, _, err := s.receive(ctx, c, &v1.ClientFrame_Ack{Generation: r.GetGeneration(), Receipts: r.GetReceipts()})
	return out, err
}

// NackSubscriptionMessages 在原内容仍可用时重新安排投递。
func (s *Service) NackSubscriptionMessages(ctx context.Context, r *v1.NackSubscriptionMessagesRequest) (
	*v1.SubscriptionReceiptBatch, error,
) {
	c, err := change(ctx, "nack", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	out, _, err := s.receive(ctx, c, &v1.ClientFrame_Nack{Generation: r.GetGeneration(), Receipts: r.GetReceipts()})
	return out, err
}

// ExtendSubscriptionLeases 在累计领取期限和原保留边界内逐项续租。
func (s *Service) ExtendSubscriptionLeases(ctx context.Context, r *v1.ExtendSubscriptionLeasesRequest) (
	*v1.SubscriptionReceiptBatch, error,
) {
	c, err := change(ctx, "extend", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	out, _, err := s.receive(ctx, c, &v1.ClientFrame_Extend{Generation: r.GetGeneration(), Receipts: r.GetReceipts()})
	return out, err
}

type receipt interface {
	GetPosition() int64
	GetReceiptToken() string
}

func receipts[T receipt](rows []T) ([]biz.Receipt, error) {
	if len(rows) == 0 || len(rows) > biz.MaxBatch {
		return nil, biz.ErrInvalid
	}
	items := make([]biz.Receipt, len(rows))
	for i, r := range rows {
		token, err := biz.TokenDigest(r.GetReceiptToken())
		if err != nil {
			return nil, err
		}
		item := biz.Receipt{Position: r.GetPosition(), Token: token}
		switch v := any(r).(type) {
		case *v1.SubscriptionNack:
			item.Duration = v.GetRetryDelay().AsDuration()
			item.Reason = strings.TrimPrefix(v.GetReason().String(), "SUBSCRIPTION_NACK_REASON_")
		case *v1.SubscriptionExtension:
			item.Duration = v.GetExtension().AsDuration()
		}
		items[i] = item
	}
	return items, nil
}

type confirmation interface {
	proto.Message
	GetGeneration() int64
}

func (s *Service) receive(ctx context.Context, c biz.Command, r confirmation) (
	*v1.SubscriptionReceiptBatch, biz.Permit, error,
) {
	if err := fingerprint(&c, r); err != nil {
		return nil, biz.Permit{}, err
	}
	var rows []biz.Receipt
	var err error
	switch v := r.(type) {
	case *v1.ClientFrame_Ack:
		rows, err = receipts(v.GetReceipts())
	case *v1.ClientFrame_Nack:
		rows, err = receipts(v.GetReceipts())
	case *v1.ClientFrame_Extend:
		rows, err = receipts(v.GetReceipts())
	default:
		return nil, biz.Permit{}, biz.ErrInvalid
	}
	if err != nil {
		return nil, biz.Permit{}, err
	}
	batch, p, err := s.Domain.Receive(ctx, c, r.GetGeneration(), rows)
	if err != nil {
		return nil, biz.Permit{}, err
	}
	out := &v1.SubscriptionReceiptBatch{Generation: batch.Generation, Committed: batch.Committed}
	for _, item := range batch.Results {
		code := v1.SubscriptionReceiptResult_Result_value["RESULT_"+item.Result]
		out.Results = append(out.Results, &v1.SubscriptionReceiptResult{
			Position: item.Position, Result: v1.SubscriptionReceiptResult_Result(code),
			VisibleTime: stamp(item.Visible), LeaseExpireTime: stamp(item.Until),
		})
	}
	return out, p, nil
}
