package service

import (
	"context"
	"strconv"
	"strings"

	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// DLQService 提供跨租户死信与平台批量重放任务接口。
type DLQService struct {
	datav1.UnimplementedDlqMessageServiceServer
	datav1.UnimplementedDlqReplayTaskServiceServer
	uc       *dlq.Usecase
	messages *pagination.Codec
	tasks    *pagination.Pager
}

// NewDLQService 使用键集游标分页列出死信，使用管理列表分页列出任务。
func NewDLQService(uc *dlq.Usecase, key, previous string) (*DLQService, error) {
	msg, err := pagination.NewPager(key, previous, pagination.WithPageSizeLimits(20, 50))
	if err != nil {
		return nil, err
	}
	tasks, err := pagination.NewPager(key, previous, pagination.WithPageSizeLimits(20, 100))
	if err != nil {
		return nil, err
	}
	return &DLQService{uc: uc, messages: msg.Codec(), tasks: tasks}, nil
}

// ListDlqConsumers 返回所有有死信的来源和重放能力。
func (s *DLQService) ListDlqConsumers(ctx context.Context, _ *datav1.ListDlqConsumersRequest) (
	*datav1.ListDlqConsumersResponse, error,
) {
	rows, err := s.uc.Consumers(ctx)
	if err != nil {
		return nil, err
	}
	out := &datav1.ListDlqConsumersResponse{}
	for _, row := range rows {
		svc, durable := row.Consumer.Parts()
		out.DlqConsumers = append(out.DlqConsumers, &datav1.DlqConsumer{
			Name: row.Consumer.Name(), Service: svc, Durable: durable, MessageCount: row.Count,
			Replayable: row.Consumer.CheckReplay() == nil,
		})
	}
	return out, nil
}

func dlqConsumerFilter(raw string) (dlq.Consumer, error) {
	conds, err := listing.ParseFilter(raw, map[string]listing.FilterField{"consumer": {}})
	if err != nil {
		return "", err
	}
	var c dlq.Consumer
	for _, cond := range conds {
		value, ok := dlq.ParseConsumer(cond.Value)
		if !ok || cond.Op != listing.OpEq || (c != "" && c != value) {
			return "", listing.InvalidFilter("consumer 必须是同一来源的资源名，且只支持等值过滤")
		}
		c = value
	}
	return c, nil
}

// ListDlqMessages 令牌绑定租户与过滤条件；列表响应只含元数据。
func (s *DLQService) ListDlqMessages(ctx context.Context, req *datav1.ListDlqMessagesRequest) (
	*datav1.ListDlqMessagesResponse, error,
) {
	p, err := s.uc.Operator(ctx)
	if err != nil {
		return nil, err
	}
	c, err := dlqConsumerFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	hash := pagination.FilterHash("dlqMessages", p.TenantID, req.GetFilter())
	page, err := s.messages.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(),
	}, hash)
	if err != nil {
		return nil, err
	}
	after, err := dlqCursor(page, req.GetPageToken())
	if err != nil {
		return nil, err
	}
	rows, more, err := s.uc.Messages(ctx, c, after, page.PageSize)
	if err != nil {
		return nil, err
	}
	out := &datav1.ListDlqMessagesResponse{}
	for i := range rows {
		out.DlqMessages = append(out.DlqMessages, dlqMessage(rows[i]))
	}
	if more {
		cursor := []string{strconv.FormatUint(rows[len(rows)-1].Sequence, 10)}
		out.NextPageToken, err = s.messages.NextKeyset(true, cursor, hash)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func dlqCursor(page pagination.Position, token string) (uint64, error) {
	if token == "" {
		return 0, nil
	}
	if len(page.Keyset) != 1 || page.Offset != 0 {
		return 0, pagination.ErrInvalidPageToken
	}
	seq, err := strconv.ParseUint(page.Keyset[0], 10, 64)
	if err != nil || seq == 0 {
		return 0, pagination.ErrInvalidPageToken
	}
	return seq, nil
}

func dlqSequence(name string) (uint64, error) {
	raw, ok := strings.CutPrefix(name, "dlqMessages/")
	seq, err := strconv.ParseUint(raw, 10, 63)
	if !ok || err != nil || seq == 0 || raw[0] == '0' {
		return 0, biz.ErrDLQMessageNotFound.WithMetadata("dlq_message", name)
	}
	return seq, nil
}

func dlqMessage(m dlq.Metadata) *datav1.DlqMessage {
	out := &datav1.DlqMessage{
		Name: m.Name(), Mid: m.MID, EventType: m.EventType, Subject: m.Subject, Origin: m.Origin,
		DeliveryCount: m.DeliveryCount, Reason: m.Reason, CreateTime: timestamppb.New(m.CreateTime),
		ReplayCount: m.ReplayCount, PayloadSizeBytes: m.Size, Replayable: m.Replayable,
	}
	if m.Consumer != "" {
		out.Consumer = m.Consumer.Name()
	}
	if m.Tenant != "" {
		out.Tenant = "tenants/" + m.Tenant
	}
	if !m.EventTime.IsZero() {
		out.EventTime = timestamppb.New(m.EventTime)
	}
	return out
}

// GetDlqMessage 在查看审计提交后，按 ce-type 解码并脱敏。未知类型与损坏的正文限长返回。
func (s *DLQService) GetDlqMessage(ctx context.Context, req *datav1.GetDlqMessageRequest) (*datav1.DlqMessage, error) {
	seq, err := dlqSequence(req.GetName())
	if err != nil {
		return nil, err
	}
	m, err := s.uc.View(ctx, seq)
	if err != nil {
		return nil, err
	}
	out := dlqMessage(m.Metadata)
	out.PayloadJson = dlqPayload(m.EventType, m.Body)
	if out.PayloadJson == "" {
		out.Payload = m.Body[:min(len(m.Body), 64<<10)]
	}
	return out, nil
}

// ReplayDlqMessage 重放一条消息并返回本次的次数与去重结果。
func (s *DLQService) ReplayDlqMessage(ctx context.Context, req *datav1.ReplayDlqMessageRequest) (
	*datav1.ReplayDlqMessageResponse, error,
) {
	seq, err := dlqSequence(req.GetName())
	if err != nil {
		return nil, err
	}
	n, duplicate, err := s.uc.Replay(ctx, seq)
	if err != nil {
		return nil, err
	}
	return &datav1.ReplayDlqMessageResponse{ReplayCount: n, Duplicate: duplicate}, nil
}

// DiscardDlqMessage 审计理由后丢弃一条死信。
func (s *DLQService) DiscardDlqMessage(ctx context.Context, req *datav1.DiscardDlqMessageRequest) (
	*datav1.DiscardDlqMessageResponse, error,
) {
	seq, err := dlqSequence(req.GetName())
	if err != nil {
		return nil, err
	}
	if err := s.uc.Discard(ctx, seq, req.GetReason()); err != nil {
		return nil, err
	}
	return &datav1.DiscardDlqMessageResponse{}, nil
}
