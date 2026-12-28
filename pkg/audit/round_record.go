package audit

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
)

type roundRecord struct {
	event     mq.Event
	uncertain bool
}

func (r *Round) record(ctx context.Context, s *scanRound) (*roundRecord, error) {
	rec := *r.opts.Recorder
	rec.clock = r.opts.Clock
	actor := SystemActor(rec.service)
	values, err := structpb.NewStruct(r.values(s))
	if err != nil {
		return nil, fmt.Errorf("audit: 平台扫描摘要: %w", err)
	}
	e := Entry{
		TenantID: PlatformTenantID, Actor: &actor, Entity: "scan", Action: r.opts.Scope,
		ResourceType: rec.service + ".iot/Scan", ResourceName: "scans/" + s.id, New: values,
	}
	if s.count.failures != 0 {
		e.Result = eventv1.AuditRecord_RESULT_FAILED
		e.ErrorReason = s.count.reason
	}
	// 平台任务不继承触发刷新请求的租户、方法、客户端地址或追踪属性。写事务仍使用调用方的截止与取消。
	ev, err := rec.event(roundContext(ctx), e)
	if err != nil {
		return nil, err
	}
	return &roundRecord{event: ev}, nil
}

// 一次平台任务可能由多个租户的请求共同触发。只转交调用的截止与取消，
// 避免发件箱消息继承某次请求的身份、traceparent、tracestate 或 baggage。
type scanContext struct{ context.Context }

func (scanContext) Value(any) any { return nil }

func roundContext(ctx context.Context) context.Context {
	return db.WithTenant(scanContext{ctx}, PlatformTenantID)
}

func (r *Round) persist(ctx context.Context, rec *roundRecord) error {
	app := r.opts.App
	return app.InTx(roundContext(ctx), func(ctx context.Context) error {
		tx := app.Conn(ctx)
		if rec.uncertain {
			found, err := rec.confirm(tx)
			if err != nil || found {
				return err
			}
		}
		if err := r.opts.Recorder.writer.Add(ctx, tx, rec.event); err != nil {
			return err
		}
		// INSERT 已执行，但在收到 COMMIT 的肯定结果前，必须保留原事件身份。
		rec.uncertain = true
		return nil
	})
}

func (r *Round) confirm(ctx context.Context, rec *roundRecord) (bool, error) {
	var found bool
	app := r.opts.App
	err := app.InTx(roundContext(ctx), func(ctx context.Context) error {
		var err error
		found, err = rec.confirm(app.Conn(ctx))
		return err
	}, db.ReadOnly())
	return found, err
}

// 仅当提交回包丢失时查发件箱。相同 ID 必须匹配原主体、轮次及所有统计，不能把冲突当作提交成功。
func (rec *roundRecord) confirm(tx *gorm.DB) (bool, error) {
	ev := rec.event
	var row struct{ Payload []byte }
	q := tx.Raw("SELECT payload FROM mq_outbox WHERE tenant_id=? AND id=? AND subject=? AND ce_type=?",
		PlatformTenantID, ev.ID, ev.Subject, ev.Type).Scan(&row)
	if q.Error != nil {
		return false, fmt.Errorf("audit: 核对平台扫描发件箱: %w", q.Error)
	}
	if q.RowsAffected == 0 {
		return false, nil
	}
	var previous eventv1.AuditRecord
	if err := proto.Unmarshal(row.Payload, &previous); err != nil {
		return false, fmt.Errorf("audit: 解码平台扫描审计: %w", err)
	}
	if !proto.Equal(&previous, ev.Payload) {
		return false, errors.New("audit: 平台扫描事件与原轮次不符")
	}
	return true, nil
}
