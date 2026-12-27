package data

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

const (
	ceRevoked      = "iot.iam.token.revoked.v1"
	tenantDisabled = "iot.iam.tenant.disabled.v1"
)

// Handlers 为同一广播组件构建权限、登录会话吊销与租户停用处理器。
func Handlers(az *authz.Authorizer, maxJump int64, signals biz.Signals, clk clock.Clock, m *Metrics,
) []iamclient.Handler {
	return []iamclient.Handler{
		permissionHandler{iamclient.NewPermissionHandler(az, nil, maxJump), signals},
		revocationHandler{ceRevoked, signals, clk, m},
		revocationHandler{tenantDisabled, signals, clk, m},
	}
}

type revocationHandler struct {
	event   string
	signals biz.Signals
	clk     clock.Clock
	metrics *Metrics
}

// Subject 返回本处理器的订阅主题。
func (h revocationHandler) Subject() string {
	if h.event == ceRevoked {
		return mq.DomainSubject("iam", "token", "revoked")
	}
	return mq.DomainSubject("iam", "tenant", "disabled")
}

// Reset 保留已有记录。缺失的吊销由令牌到期兜底。
func (revocationHandler) Reset() {}

// Handle 核对整个事件后再提交更新，避免部分非法的会话列表造成部分吊销。
func (h revocationHandler) Handle(ctx context.Context, m *mq.Message) error {
	var payload proto.Message = &iamv1.TokenRevokedPayload{}
	if h.event == tenantDisabled {
		payload = &iamv1.TenantStateChangedPayload{}
	}
	event, err := broadcast.DecodeDomainEvent(m, h.event, payload)
	if err != nil {
		return err
	}
	tid, err := uuid.Parse(event.GetTenantId())
	if err != nil {
		return fmt.Errorf("push: 吊销广播租户非法: %w", err)
	}
	if err = event.GetOccurTime().CheckValid(); err != nil {
		return fmt.Errorf("push: occur_time 非法: %w", err)
	}
	apply, err := h.validate(tid, payload)
	if err != nil {
		return err
	}
	occur := event.GetOccurTime().AsTime()
	if h.clk.Since(occur) > 20*time.Minute {
		return broadcast.ErrIgnored
	}
	apply()
	metrics.ObserveCtx(ctx, h.metrics.lag, max(0, h.clk.Since(occur).Seconds()))
	return nil
}

func (h revocationHandler) validate(tid uuid.UUID, payload proto.Message) (func(), error) {
	switch p := payload.(type) {
	case *iamv1.TenantStateChangedPayload:
		if !p.GetDisabled() || !p.GetChangeTime().IsValid() {
			return nil, errors.New("push: 租户停用缺少标记或时间")
		}
		return func() { h.signals.TenantDisabled(tid, p.GetChangeTime().AsTime()) }, nil
	case *iamv1.TokenRevokedPayload:
		uid, err := uuid.Parse(p.GetUserId())
		if err != nil {
			return nil, fmt.Errorf("push: user_id 非法: %w", err)
		}
		if p.GetRefreshAllowed() {
			if p.GetMinUserVersion() <= 0 {
				return nil, errors.New("push: 缺少用户授权版本")
			}
			return func() { h.signals.UserVersionRaised(tid, uid, p.GetMinUserVersion()) }, nil
		}
		if len(p.GetSessionIds()) == 0 {
			return nil, errors.New("push: 缺少会话标识")
		}
		ids := make([]uuid.UUID, len(p.GetSessionIds()))
		for i, value := range p.GetSessionIds() {
			id, err := uuid.Parse(value)
			if err != nil {
				return nil, fmt.Errorf("push: session_id 非法: %w", err)
			}
			ids[i] = id
		}
		return func() { h.signals.SessionsRevoked(tid, uid, ids) }, nil
	default:
		return nil, errors.New("push: 未知吊销广播")
	}
}
