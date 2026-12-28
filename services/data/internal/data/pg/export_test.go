package pg

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
)

func TestExportTaskSafeError(t *testing.T) {
	secret := "tenant/attempt/hidden"
	reason := biz.ErrExportLimitExceeded.Reason()
	for _, tc := range []struct{ reason, dim, limit, want, publicLimit string }{
		{reason, "raw_bytes", "65536", reason, "65536"},
		{reason, "rows", "00012", reason, "12"},
		{reason, "stage_refs", secret, reason, ""},
		{reason, "object", "1", reason, ""},
		{secret, secret, secret, errorx.ReasonInternal, ""},
		{errorx.ReasonPermissionDenied, "rows", "1", errorx.ReasonPermissionDenied, ""},
	} {
		detail, err := anypb.New(&errdetails.ErrorInfo{Reason: tc.reason, Metadata: map[string]string{"dimension": tc.dim, "limit": tc.limit, "url": secret}})
		require.NoError(t, err)
		other, err := anypb.New(&timestamppb.Timestamp{})
		require.NoError(t, err)
		task, err := publicTask(&lro.Task{
			Kind: export.Kind, Params: []byte(`{"Format":"csv"}`), State: lro.StateFailed,
			Error: &statuspb.Status{Code: 8, Message: secret, Details: []*anypb.Any{other, detail}},
		})
		require.NoError(t, err)
		require.Equal(t, tc.want, task.Reason)
		require.Equal(t, tc.publicLimit, task.Limit)
		if tc.publicLimit == "" {
			require.Empty(t, task.Dimension)
		} else {
			require.Equal(t, tc.dim, task.Dimension)
		}
		require.NotContains(t, task.Reason, secret)
	}
	for _, task := range []lro.Task{
		{Kind: "dlq", Params: []byte(`{"Format":"csv"}`)},
		{Kind: export.Kind, Params: []byte(`{"Format":"bad"}`)},
		{Kind: export.Kind, Params: []byte(`{"Format":"csv"}`), State: lro.StateSucceeded, Result: []byte("broken")},
	} {
		_, err := publicTask(&task)
		require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	}
	_, err := (&exportRow{Error: []byte("bad")}).task()
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}

type stepFailure struct {
	lro.StepContext
	cause error
}

func (s *stepFailure) Fail(err error) error { s.cause = err; return nil }

func TestExportStepLeaseAndFailures(t *testing.T) {
	tid := idgen.New()
	ex := &Exports{Service: &export.Service{Enabled: func(id uuid.UUID) bool { return id == tid }}}
	task := &lro.Task{TenantID: tid, Kind: export.Kind}
	ctx := t.Context()
	sc := new(stepFailure)
	_, err := ex.Next(&lro.Task{Kind: "dlq"})
	require.ErrorIs(t, err, lro.ErrInvalidTask)
	_, err = ex.Prepare(ctx, task)
	require.True(t, mq.IsPermanent(err))
	_, err = exportFailure(export.ErrCheckpoint)
	require.True(t, mq.IsPermanent(err))
	_, err = exportFailure(biz.ErrRateLimited)
	require.ErrorIs(t, err, biz.ErrRateLimited)
	_, err = exportFailure(errors.New("连接中断"))
	require.ErrorIs(t, err, biz.ErrUnavailable)
	p, err := exportFailure(biz.ErrDeviceNotFound)
	require.NoError(t, err)
	require.NoError(t, ex.Apply(ctx, nil, task, p, sc))
	require.ErrorIs(t, sc.cause, biz.ErrDeviceNotFound)
	sc.cause = nil
	require.ErrorIs(t, ex.Apply(ctx, nil, task, nil, sc), lro.ErrInvalidTask)
	for _, lease := range []func() bool{nil, func() bool { return false }} {
		next := preparedExport{outcome: export.Outcome{Lease: lease}}
		require.ErrorIs(t, ex.Apply(ctx, nil, task, next, sc), biz.ErrUnavailable)
		require.NoError(t, sc.cause)
	}
	task.TenantID = idgen.New()
	require.NoError(t, ex.Apply(ctx, nil, task, preparedExport{}, sc))
	require.ErrorIs(t, sc.cause, biz.ErrPermissionDenied)
	require.NoError(t, ex.AfterTerminal(ctx, &lro.Task{Kind: "dlq"}, lro.StateSucceeded))
	require.ErrorIs(t, ex.OnTerminal(ctx, nil, &lro.Task{Kind: "dlq"}, lro.StateFailed), lro.ErrInvalidTask)
	require.NoError(t, DeleteExportSpecs(ctx, nil, tid, []lro.ExpiredTask{{Kind: "dlq"}}))
	_, _, _, err = exportJSON(export.Spec{Selection: export.Selection{Path: strings.Repeat("a", 32768)}})
	require.ErrorIs(t, err, biz.ErrExportLimitExceeded)
}
