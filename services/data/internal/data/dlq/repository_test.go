package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

type auditSink struct {
	transactions []uuid.UUID
	events       []mq.Event
	err          error
}

func (s *auditSink) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context, *gorm.DB) error) error {
	s.transactions = append(s.transactions, tenant)
	return fn(ctx, nil)
}

func (s *auditSink) Add(_ context.Context, _ *gorm.DB, ev mq.Event) error {
	s.events = append(s.events, ev)
	return s.err
}

func TestAuditAttribution(t *testing.T) {
	sink := &auditSink{}
	recorder, err := audit.NewRecorder("data", sink)
	require.NoError(t, err)
	repo := NewRepository(sink, nil, nil, recorder, nil)
	p := &principal.Principal{TenantID: audit.PlatformTenantID, Type: principal.TypeUser, ID: idgen.New().String()}
	ctx := principal.WithPrincipal(t.Context(), p)
	err = repo.Record(ctx, dlq.Audit{
		Action: "discard_failed", ErrorReason: "TIMEOUT", DiscardReason: "不再需要",
		Message: dlq.Metadata{Consumer: "device.device-status", Sequence: 23, Tenant: ""},
	})
	require.NoError(t, err)
	require.Equal(t, uuid.MustParse(audit.PlatformTenantID), sink.transactions[0])
	ev := sink.events[0]
	rec := ev.Payload.(*eventv1.AuditRecord)
	require.Equal(t, audit.PlatformTenantID, rec.GetTenantId())
	require.Equal(t, p.ID, rec.GetActor().GetId())
	require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, rec.GetResult())
	require.Equal(t, "TIMEOUT", rec.GetErrorReason())
	require.Equal(t, "不再需要", rec.GetNewValue().GetFields()["discard_reason"].GetStringValue())
	require.NoError(t, repo.AuditCleanup(ctx, 12, 5))
	cleanup := sink.events[1].Payload.(*eventv1.AuditRecord)
	require.Equal(t, "data", cleanup.GetActor().GetId())
	require.Equal(t, "cleaned", cleanup.GetAction())
	require.Equal(t, 12.0, cleanup.GetNewValue().GetFields()["deleted_count"].GetNumberValue())
	require.Equal(t, 5.0, cleanup.GetNewValue().GetFields()["failed_count"].GetNumberValue())
	sink.err = errors.New("outbox unavailable")
	err = repo.Record(ctx, dlq.Audit{Action: "viewed"})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.ErrorIs(t, err, sink.err)
}

func TestTaskAuditEncodingFailure(t *testing.T) {
	ctx := t.Context()
	failure := errors.New("编码失败")
	invalid := &dlq.Task{}
	valid := &dlq.Task{ID: idgen.New()}
	repo := NewRepository(nil, nil, nil, nil, func(v *dlq.Task) (*datav1.DlqReplayTask, error) {
		if v == invalid {
			return nil, failure
		}
		return &datav1.DlqReplayTask{Name: dlq.TaskName(v.ID)}, nil
	})
	require.ErrorIs(t, repo.recordTask(ctx, nil, "created", nil, invalid), failure)
	require.ErrorIs(t, repo.recordTask(ctx, nil, "canceled", invalid, valid), failure)
}

func TestCorruptedStep(t *testing.T) {
	ctx := t.Context()
	steps := NewSteps(nil, nil, noop.NewTracerProvider().Tracer("test"))
	for _, raw := range []string{"{", "{}", `{"total_count":1}`} {
		row := &lro.Task{
			Params: json.RawMessage(raw), Checkpoint: json.RawMessage("{}"), Result: json.RawMessage("{}"),
		}
		_, err := steps.Prepare(ctx, row)
		require.True(t, mq.IsPermanent(err))
		require.True(t, mq.IsPermanent(steps.Apply(ctx, nil, row, &dlq.Prepared{}, nil)))
		require.True(t, mq.IsPermanent(steps.Apply(ctx, nil, row, nil, nil)))
	}
	v, err := task(&lro.Task{
		Params:     json.RawMessage(`{"last_sequence":2,"total_count":1}`),
		Checkpoint: json.RawMessage("{}"), Result: json.RawMessage("{}"), Error: &statuspb.Status{Code: 14},
	})
	require.NoError(t, err)
	require.JSONEq(t, `{"code":14}`, string(v.ErrorStatus))
}
