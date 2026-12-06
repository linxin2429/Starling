package data

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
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
		s, ok := v.(string)
		if !ok {
			return nil, errors.New("不支持")
		}
		return &productv1.Category{DisplayName: s}, nil
	})
	d, a, records := newAuditor(t, enc)
	user := &principal.Principal{Type: principal.TypeUser, ID: "u1", Name: "Alice", TenantID: testTenant.String()}
	ctx := principal.WithPrincipal(context.Background(), user)
	require.NoError(t, NewTransactor(d).InTx(ctx, testTenant, func(ctx context.Context) error {
		return a.Record(ctx,
			biz.AuditEntry{
				TenantID: testTenant, Entity: "product", Action: "updated", ResourceType: "product.iot/Product",
				ResourceName: "products/p1", Old: "old", New: "new", ChangedFields: []string{"display_name"},
			},
			biz.AuditEntry{
				TenantID: biz.PlatformTenantID, Entity: "category", Action: "created",
				ResourceType: "product.iot/Category", ResourceName: "categories/c1", New: "c",
				Actor: &biz.Actor{
					Type: principal.TypeUser, ID: "u2", DisplayName: "Ops", TenantID: biz.PlatformTenantID.String(),
					SessionID: "s1",
				},
			},
		)
	}))
	recs := records()
	require.Len(t, recs, 2)
	assert.Equal(t, "updated", recs[0].GetAction())
	assert.Equal(t, "old", recs[0].GetOldValue().GetFields()["display_name"].GetStringValue())
	assert.Equal(t, testTenant.String(), recs[0].GetTenantId())
	assert.Equal(t, "u1", recs[0].GetActor().GetId())
	assert.Equal(t, []string{"display_name"}, recs[0].GetChangedFields())
	assert.NotNil(t, recs[0].GetOldValue())
	assert.NotNil(t, recs[0].GetNewValue())
	assert.Equal(t, biz.PlatformTenantID.String(), recs[1].GetTenantId())
	assert.Equal(t, "u2", recs[1].GetActor().GetId(), "显式指定的操作者")
	assert.Nil(t, recs[1].GetOldValue(), "没有前值")
}

func TestAuditorErrors(t *testing.T) {
	t.Parallel()
	enc := encoderFunc(func(any) (proto.Message, error) { return nil, errors.New("未注册") })
	_, a, _ := newAuditor(t, enc)
	entry := biz.AuditEntry{TenantID: testTenant, Entity: "product", Action: "created", New: 1}
	require.ErrorIs(t, a.Record(context.Background(), entry), errNotInTx)
	tests := []struct {
		name  string
		entry biz.AuditEntry
	}{
		{"encode_new_failed", entry},
		{"encode_old_failed", biz.AuditEntry{TenantID: testTenant, Entity: "product", Action: "updated", Old: 1}},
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
