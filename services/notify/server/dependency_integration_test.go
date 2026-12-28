//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type unavailableDependency struct {
	*flow
	kind string
}

func (u unavailableDependency) Check(ctx context.Context, t uuid.UUID, grants []biz.Grant) ([]biz.Grant, error) {
	if u.kind == "IAM" {
		return nil, biz.ErrUnavailable
	}
	return u.flow.Check(ctx, t, grants)
}

func (u unavailableDependency) Source(ctx context.Context, t uuid.UUID, in *biz.Intent) (biz.Evidence, error) {
	if u.kind == in.Source {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	return u.flow.Source(ctx, t, in)
}

func (f *flow) blockWork(t *testing.T, r *v1.NotificationRoute, dependency string) {
	t.Helper()
	short, normal := f.request(r), f.request(r)
	short.OccurredAt = timestamppb.New(f.clock.Now().Add(-40 * time.Second))
	short.ExpiresAt = timestamppb.New(f.clock.Now().Add(20 * time.Second))
	f.accept(t, short)
	f.accept(t, normal)
	if dependency == biz.SourceAlarm {
		f.drain(t, 2)
	}
	f.transaction(t, f.tenant, func(tx *gorm.DB) error {
		return tx.Exec(`UPDATE notify_work SET generation=6
 WHERE tenant_id=? AND finished_at IS NULL AND due_at<=?`, f.tenant, f.clock.Now()).Error
	})
	engine := f.withController(t, f.store, unavailableDependency{f, dependency})
	items, err := engine.Claim(t.Context(), 10)
	requireOK(t, err)
	require.Len(t, items, 2)
	for i := range items {
		w := items[i]
		require.Equal(t, int64(7), w.Generation)
		require.ErrorIs(t, engine.Process(t.Context(), w), biz.ErrUnavailable)
	}
	var rows []struct{ DueAt, ProbeAt time.Time }
	f.transaction(t, f.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT due_at,probe_at FROM notify_work WHERE tenant_id=? AND blocked_by=?
 AND finished_at IS NULL ORDER BY due_at LIMIT 3`, f.tenant, dependency).Scan(&rows).Error
	})
	require.Len(t, rows, 2)
	require.Equal(t, short.GetExpiresAt().AsTime(), rows[0].DueAt.UTC())
	require.Equal(t, f.clock.Now().Add(time.Minute), rows[1].DueAt.UTC())
	require.NotEqual(t, rows[0].ProbeAt.IsZero(), rows[1].ProbeAt.IsZero())
	f.drain(t, 0)
}

func dependencyFlow(t *testing.T, f *flow) {
	route := f.route(t, f.channel(t), f.template(t))
	// 普通时段或额度等待没有阻塞依赖，所有复核成功后仍保持原计划。
	later := f.request(route)
	f.accept(t, later)
	f.drain(t, 1)
	waiting, err := f.system.Claim(t.Context(), 1)
	requireOK(t, err)
	require.Len(t, waiting, 1)
	requireOK(t, f.store.Tx(t.Context(), f.tenant, func(ctx context.Context) error {
		return f.store.Finish(ctx, waiting[0], f.clock.Now().Add(time.Minute))
	}))
	f.blockWork(t, route, "IAM")
	f.clock.Advance(100 * time.Millisecond)
	f.accept(t, f.request(route))
	f.drain(t, 1)
	f.drain(t, 3)
	f.drain(t, 2)
	f.drain(t, 0)
	require.Len(t, f.hints, 3)
	// 来源阻塞后全部实例都可从同一持久候选中选出一个复核者，无须等待下一封通知。
	f.blockWork(t, route, biz.SourceAlarm)
	f.clock.Advance(time.Second)
	w := f.raceForLease(t)
	require.True(t, w.Probe)
	require.Equal(t, "deliver", w.Kind)
	requireOK(t, f.system.Process(t.Context(), w))
	f.drain(t, 1)
	f.drain(t, 0)
	require.Len(t, f.hints, 5)
	require.Equal(t, int32(1), f.result(t, later).GetCounts().GetPending())
	f.clock.Advance(time.Minute)
	f.drain(t, 1)
	require.Len(t, f.hints, 6)
}
