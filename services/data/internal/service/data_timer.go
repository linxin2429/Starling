package service

import (
	"context"
	"errors"
	"strconv"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// DataTimer 只验证到期凭据、登记唤醒或巡检，消息处理过程中不执行时序查询。
type DataTimer struct {
	Clock   clock.Clock
	Hint    func(context.Context, uuid.UUID, uuid.UUID, rollup.Occurrence) error
	Inspect func(context.Context, time.Time) error
}

// Handle 对伪造或同序号冲突的消息作永久失败。PG 暂不可用时退避重投。
func (h DataTimer) Handle(ctx context.Context, d *mq.Delivery) error {
	var f eventv1.TimerFired
	if err := d.Unmarshal(&f); err != nil {
		return mq.Permanent(rollup.ErrConflict)
	}
	if err := protovalidate.Validate(&f); err != nil {
		return mq.Permanent(rollup.ErrConflict)
	}
	id, err := internalID(f.FireId, false)
	if err != nil || !h.valid(d, &f, id) {
		return mq.Permanent(rollup.ErrConflict)
	}
	switch f.Kind {
	case "orphan_check":
		return h.orphan(ctx, d, &f)
	case "cron":
		return h.cron(ctx, &f, id, d.Tenant())
	default:
		return mq.Permanent(rollup.ErrConflict)
	}
}

func (h DataTimer) valid(d *mq.Delivery, f *eventv1.TimerFired, id uuid.UUID) bool {
	tenant := d.Tenant()
	at := f.FireTime.AsTime()
	return id.Version() == 7 && id.String() == d.ID() && tenant != uuid.Nil && f.TenantId == tenant.String() &&
		f.Owner == "data" && d.Subject == mq.TimerSubject("data", f.Kind) && len(f.Payload) == 0 &&
		d.Type() == mq.CETypeTimerFired && !at.After(h.Clock.Now()) && trustedEnvelope(&d.Message, "scheduler", at)
}

func (h DataTimer) orphan(ctx context.Context, d *mq.Delivery, f *eventv1.TimerFired) error {
	at := f.FireTime.AsTime()
	version, err := strconv.ParseInt(at.UTC().Format("20060102"), 10, 64)
	if err != nil || f.Version != version || f.Key != f.Kind || f.TenantId != audit.PlatformTenantID ||
		d.Replay() != 0 ||
		f.CronRevision != 0 || f.OccurrenceId != "" || f.OccurrenceSeq != 0 || !rollup.ValidAt(at, 10) ||
		at.UTC().Hour() != 2 {
		return mq.Permanent(rollup.ErrConflict)
	}
	return h.Inspect(ctx, at)
}

func (h DataTimer) cron(ctx context.Context, f *eventv1.TimerFired, id, tenant uuid.UUID) error {
	at := f.FireTime.AsTime()
	key, err := internalID(f.Key, false)
	if err != nil || key.Version() != 7 || f.CronRevision < 1 || f.Version < 1 ||
		f.OccurrenceSeq != f.Version ||
		f.OccurrenceId != f.FireId || !rollup.ValidAt(at, rollup.Minute(tenant)) {
		return mq.Permanent(rollup.ErrConflict)
	}
	err = h.Hint(ctx, tenant, key, rollup.Occurrence{
		Seq: f.Version, Revision: f.CronRevision, FireID: id,
		FireTime: at,
	})
	if errors.Is(err, rollup.ErrConflict) {
		return mq.Permanent(err)
	}
	return err
}
