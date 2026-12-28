//go:build integration

package data_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

func TestScopeJournalSerializesCommits(t *testing.T) {
	e := newDeviceEnv(t)
	clk := clock.NewFake(testNow)
	d := data.New(e.db.App, clk, idgen.V7{})
	j := data.NewScopeJournal(d, outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk, IDs: idgen.V7{}}))
	tenant := idgen.New()
	ds := []biz.ScopeDelta{
		{After: &biz.ScopeRow{Device: &biz.ScopeDevice{
			ID: idgen.New(), Name: "meter", ProductID: idgen.New(), Revision: 1,
			Tags: map[string]string{"room": "private-value"},
		}}},
		{After: &biz.ScopeRow{Member: &biz.ScopeMember{GroupID: idgen.New(), DeviceID: idgen.New()}}},
	}
	errAbort := errors.New("取消")
	write := func(ctx context.Context, abort bool) error {
		return e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
			if err := j.AppendScope(ctx, tenant, ds); err != nil {
				return err
			}
			if abort {
				return errAbort
			}
			return nil
		})
	}
	ctx := t.Context()
	require.NoError(t, j.AppendScope(ctx, tenant, nil))
	require.Error(t, j.AppendScope(ctx, tenant, ds))
	require.ErrorIs(t, write(ctx, true), errAbort)
	require.NoError(t, write(ctx, false))
	clk.Set(testNow.Add(-time.Hour))
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := range errs {
		wg.Go(func() { errs[i] = write(ctx, i == 1) })
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.ErrorIs(t, errs[1], errAbort)
	require.NoError(t, errs[2])
	u := biz.NewRuleScopeUsecase(e.tx, data.NewScopeReader(d), data.NewQueryLimiter(1, time.Second, nil))
	p, err := u.Changes(ctx, tenant, biz.ChangeQuery{})
	require.NoError(t, err)
	require.Equal(t, int64(3), p.HeadSeq)
	require.Len(t, p.Changes, 6)
	for i, c := range p.Changes {
		assert.Equal(t, int64(i/2+1), c.Seq)
		assert.Equal(t, i%2, int(c.Ordinal))
		assert.EqualValues(t, 2, c.PartCount)
		assert.Equal(t, ds[i%2], c.ScopeDelta)
		assert.True(t, c.ChangedAt.Equal(testNow.Add(time.Duration(i/2)*time.Microsecond)))
	}
	other, err := u.Changes(ctx, idgen.New(), biz.ChangeQuery{})
	require.NoError(t, err)
	assert.Empty(t, other.Changes)
	assert.Zero(t, other.HeadSeq)
	assertScopeEvents(t, e, tenant)
	e.exec(t, "DELETE FROM device_scope_change WHERE tenant_id=$1 AND scope_seq=2 AND ordinal=0", tenant)
	_, err = u.Changes(ctx, tenant, biz.ChangeQuery{})
	require.ErrorIs(t, err, biz.ErrRuleScopeGap)
}

func assertScopeEvents(t *testing.T, e *deviceEnv, tenant uuid.UUID) {
	t.Helper()
	rows, err := e.admin.Query(t.Context(), "SELECT subject,payload FROM mq_outbox WHERE tenant_id=$1", tenant)
	require.NoError(t, err)
	defer rows.Close()
	var n int
	for rows.Next() {
		n++
		var subject string
		var payload []byte
		require.NoError(t, rows.Scan(&subject, &payload))
		assert.NotContains(t, string(payload), "private-value")
		var de eventv1.DomainEvent
		require.NoError(t, proto.Unmarshal(payload, &de))
		assert.Equal(t, tenant.String(), de.GetTenantId())
		assert.Equal(t, de.GetTenantId(), de.GetAggregateId())
		assert.Equal(t, "device_scope", de.GetAggregateType())
		assert.Equal(t, "dom."+de.GetType(), subject)
		switch subject {
		case "dom.device.device.updated":
			var body devicev1.DeviceUpdatedPayload
			require.NoError(t, de.GetPayload().UnmarshalTo(&body))
			assert.Equal(t, de.GetAggregateVersion(), body.GetScopeSeq())
			assert.Len(t, body.GetDeviceIds(), 1)
		case "dom.device.group.members_changed":
			var body devicev1.GroupMembersChangedPayload
			require.NoError(t, de.GetPayload().UnmarshalTo(&body))
			assert.Equal(t, de.GetAggregateVersion(), body.GetScopeSeq())
			assert.Len(t, body.GetAddedIds(), 1)
		default:
			t.Fatalf("未知范围事件 %s", subject)
		}
	}
	require.NoError(t, rows.Err())
	require.Equal(t, 6, n)
}

func TestRuleScopeProjection(t *testing.T) {
	e := newTargetsEnv(t)
	f := e.f
	u := biz.NewRuleScopeUsecase(e.qtx, data.NewScopeReader(e.data), data.NewQueryLimiter(1, time.Second, nil))
	ctx := t.Context()
	rows, seq, more, err := u.Rows(ctx, f.tenant, biz.ScopeDevices, nil, 2)
	require.NoError(t, err)
	require.True(t, more)
	require.Len(t, rows, 2)
	assert.Zero(t, seq)
	assert.Nil(t, rows[0].Device.Connectivity)
	next, _, more, err := u.Rows(ctx, f.tenant, biz.ScopeDevices, &biz.ScopePosition{ID: rows[1].Device.ID}, 10)
	require.NoError(t, err)
	assert.False(t, more)
	assert.Len(t, next, 4)
	groups, _, _, err := u.Rows(ctx, f.tenant, biz.ScopeGroups, &biz.ScopePosition{}, 0)
	require.NoError(t, err)
	assert.Len(t, groups, 2)
	ms, _, _, err := u.Rows(ctx, f.tenant, biz.ScopeMembers, &biz.ScopePosition{}, 0)
	require.NoError(t, err)
	assert.Len(t, ms, 2)
	missing := idgen.New()
	q := biz.ScopeSelection{
		Devices: []uuid.UUID{f.byName["sensorX4"].ID, missing, f.byName["sensor-01"].ID, f.byName["sensor_3"].ID},
		Groups:  []uuid.UUID{missing, f.gDynamic, f.gStatic}, IncludeConnectivity: true,
	}
	b, err := u.Batch(ctx, f.tenant, q)
	require.NoError(t, err)
	require.Len(t, b.Devices, 4)
	require.Len(t, b.Groups, 3)
	assert.True(t, b.Devices[0].Disabled)
	assert.Equal(t, biz.ScopeDevice{ID: missing}, b.Devices[1])
	assert.Equal(t, biz.ScopeGroup{ID: missing}, b.Groups[0])
	assert.NotEmpty(t, b.Groups[1].Filter)
	assert.Equal(t, f.orgA, b.Devices[2].OrgID)
	assert.Equal(t, "sh", b.Devices[2].Tags["region"])
	assert.Equal(t, "online", string(b.Devices[2].Connectivity.State))
	assert.Equal(t, &biz.Connectivity{}, b.Devices[3].Connectivity)
	assert.Equal(t, []uint32{0, 0, 4, 0}, b.Membership)
	q.Groups = nil
	q.IncludeConnectivity = false
	b, err = u.Batch(ctx, f.tenant, q)
	require.NoError(t, err)
	assert.Empty(t, b.Groups)
	assert.Nil(t, b.Devices[2].Connectivity)
}

func TestScopePlatformGrants(t *testing.T) {
	e := newDeviceEnv(t)
	platform := e.db.Platform
	for table, forbidden := range map[string]string{
		"device_scope_change": "image", "device_security_window": "auth_failures",
		"device_security_source": "boot_id",
		"security_sample":        "value", "device_tenant_usage": "device_count",
	} {
		t.Run(table, func(t *testing.T) {
			tenant := idgen.New()
			require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
				return insertRow(ctx, e.db, table, idgen.New(), tenant)
			}))
			scan := func(col string) error {
				return platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
					return platform.Conn(ctx).Exec("SELECT " + col + " FROM " + table).Error
				}, db.ReadOnly())
			}
			require.NoError(t, scan("tenant_id"))
			require.Error(t, scan(forbidden))
		})
	}
}
