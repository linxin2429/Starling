package data

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

const sampleDay = 24 * time.Hour

type (
	sampleCountsKey struct{}
	sampleCounts    struct{ active, resolved int }
)

type leafSample struct {
	tenant, cert uuid.UUID
	end          time.Time
	remaining    *int64
}

// 以原证书的权威吊销为准，同一设备签发另一张证书不能视为替换。
// 与日巡检持有同一叶证书行锁。时钟回拨或同微秒吊销时仍保证终结证据排在最后。
func (s *Store) resolveLeaf(ctx context.Context, tx *gorm.DB, tenant, cert uuid.UUID, revoked time.Time) error {
	var end time.Time
	err := tx.Raw(`SELECT greatest(?::timestamptz, max(window_end) + interval '1 microsecond')
        FROM security_sample WHERE tenant_id=? AND subject_id=? AND NOT resolved`,
		revoked, tenant, cert).Row().Scan(&end)
	if err != nil {
		return fmt.Errorf("查询叶证书最近样本: %w", err)
	}
	return s.appendLeaf(ctx, tx, leafSample{tenant: tenant, cert: cert, end: end.UTC()})
}

// appendLeaf 以证书 ID 发布无原文的样本，日窗和终结事件各有唯一约束。
func (s *Store) appendLeaf(ctx context.Context, tx *gorm.DB, x leafSample) error {
	resolved := x.remaining == nil
	now, eventID := s.clock.Now().UTC(), idgen.New()
	start := x.end.Add(-sampleDay)
	res := tx.Exec(`INSERT INTO security_sample
        (id,tenant_id,kind,scope,subject_id,window_start,window_end,value,complete,resolved,event_id,
         created_at,updated_at,created_by,updated_by)
        VALUES (?,?,'CERT_EXPIRING','LEAF',?,?,?,?,true,?,?,?,?,'system:pki','system:pki')
        ON CONFLICT DO NOTHING`,
		idgen.New(), x.tenant, x.cert, start, x.end, x.remaining, resolved, eventID, now, now)
	if res.Error != nil {
		return fmt.Errorf("写入叶证书样本: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil
	}
	payload, err := anypb.New(&eventv1.SecuritySample{
		Kind: eventv1.SecuritySample_KIND_CERT_EXPIRING, Scope: eventv1.SecuritySample_SCOPE_LEAF,
		SubjectId: x.cert.String(), WindowStart: timestamppb.New(start), WindowEnd: timestamppb.New(x.end),
		Value: x.remaining, Complete: true, Resolved: resolved,
	})
	if err != nil {
		return fmt.Errorf("打包证书样本: %w", err)
	}
	// ce-time 只保留毫秒。时钟回拨或同微秒吊销时，向上对齐以免终结证据在接收端落到未来。
	occurred := now.Truncate(time.Millisecond)
	if occurred.Before(x.end) {
		occurred = x.end.Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond)
	}
	err = s.outbox.Add(ctx, tx, mq.Event{
		ID: eventID, Tenant: x.tenant, Time: occurred,
		Subject: mq.DomainSubject(biz.ServiceName, "security", "sampled"), Type: "iot.pki.security.sampled.v1",
		Payload: &eventv1.DomainEvent{
			Id: eventID.String(), Type: "pki.security.sampled", Source: biz.ServiceName, TenantId: x.tenant.String(),
			AggregateType: "security", AggregateId: x.cert.String(),
			OccurTime: timestamppb.New(occurred), Payload: payload,
			Actor: &eventv1.Actor{Id: biz.ServiceName, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE},
		},
	})
	if err != nil {
		return fmt.Errorf("登记证书样本事件: %w", err)
	}
	if counts, ok := ctx.Value(sampleCountsKey{}).(*sampleCounts); ok {
		if resolved {
			counts.resolved++
		} else {
			counts.active++
		}
	}
	return nil
}
