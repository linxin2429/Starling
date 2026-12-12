package data

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func newAuditor(t *testing.T, enc Encoder) (*Data, *Auditor, func() []*eventv1.AuditRecord) {
	t.Helper()
	d, fake := newFakeData(t)
	w := outbox.NewWriter(outbox.WriterOptions{Service: ServiceName, Clock: clock.NewFake(testStart), IDs: &seqIDs{}})
	rec, err := audit.NewRecorder(ServiceName, w, audit.WithClock(clock.NewFake(testStart)))
	require.NoError(t, err)
	return d, NewAuditor(d, rec, enc), func() []*eventv1.AuditRecord {
		var out []*eventv1.AuditRecord
		for _, c := range fake.Calls() {
			if len(c.Args) == 7 && c.Tx > 0 {
				r := &eventv1.AuditRecord{}
				require.NoError(t, proto.Unmarshal(c.Args[5].([]byte), r))
				out = append(out, r)
			}
		}
		return out
	}
}

func TestAuditor(t *testing.T) {
	t.Parallel()
	enc := encoderFunc(func(v any) (proto.Message, error) {
		n, ok := v.(int64)
		if !ok {
			return nil, errors.New("不支持")
		}
		return &devicev1.DeviceSecretAuditSummary{CredentialRevision: n}, nil
	})
	d, a, records := newAuditor(t, enc)
	user := &principal.Principal{Type: principal.TypeUser, ID: "u1", Name: "Alice", TenantID: testTenant.String()}
	ctx := principal.WithPrincipal(context.Background(), user)
	require.NoError(t, NewTransactor(d).InTx(ctx, testTenant, func(ctx context.Context) error {
		return a.Record(ctx,
			biz.AuditEntry{
				TenantID: testTenant, Entity: "device", Action: "secret_reset", ResourceType: "device.iot/Device",
				ResourceName: "devices/d1", Old: int64(1), New: int64(2),
			},
			biz.AuditEntry{
				TenantID: biz.PlatformTenantID, Entity: "device_task", Action: "cleaned",
				ResourceType: "device.iot/DeviceTask", ResourceName: "deviceTasks", New: int64(3),
				Actor: &biz.Actor{
					Type: principal.TypeService, ID: "device", DisplayName: "device", SessionID: "s1",
					TenantID: biz.PlatformTenantID.String(),
				},
			},
		)
	}))
	recs := records()
	require.Len(t, recs, 2)
	assert.Equal(t, "secret_reset", recs[0].GetAction())
	assert.Equal(t, testTenant.String(), recs[0].GetTenantId())
	assert.Equal(t, "u1", recs[0].GetActor().GetId())
	assert.Equal(t, []string{"credential_revision"}, recs[0].GetChangedFields(), "前后值自动比较")
	assert.NotNil(t, recs[0].GetOldValue())
	assert.Equal(t, biz.PlatformTenantID.String(), recs[1].GetTenantId())
	assert.Equal(t, "device", recs[1].GetActor().GetId(), "显式指定的操作者")
	assert.Nil(t, recs[1].GetOldValue(), "没有前值")
}

func TestAuditorErrors(t *testing.T) {
	t.Parallel()
	enc := encoderFunc(func(any) (proto.Message, error) { return nil, errors.New("未注册") })
	_, a, _ := newAuditor(t, enc)
	entry := biz.AuditEntry{TenantID: testTenant, Entity: "device", Action: "created", New: 1}
	require.ErrorIs(t, a.Record(context.Background(), entry), errNotInTx)
	tests := []struct {
		name  string
		entry biz.AuditEntry
	}{
		{"encode_new_failed", entry},
		{"encode_old_failed", biz.AuditEntry{TenantID: testTenant, Entity: "device", Action: "updated", Old: 1}},
		{"invalid_entity", biz.AuditEntry{TenantID: testTenant, Entity: "Bad Entity", Action: "created"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			d, a, _ := newAuditor(t, enc)
			err := NewTransactor(d).InTx(context.Background(), testTenant, func(ctx context.Context) error {
				return a.Record(ctx, tt.entry)
			})
			require.Error(t, err)
		})
	}
}
