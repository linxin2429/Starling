package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

type ruleFunc func(context.Context, *rulev1.ResolveRuleScriptRequest) (*rulev1.ResolveRuleScriptResponse, error)

func (f ruleFunc) ResolveRuleScript(ctx context.Context, r *rulev1.ResolveRuleScriptRequest, _ ...grpc.CallOption) (*rulev1.ResolveRuleScriptResponse, error) {
	return f(ctx, r)
}

func TestRuleScriptSource(t *testing.T) {
	const code = "const transform=() => ({secret:'never_log'})"
	hash := sha256.Sum256([]byte(code))
	k := biz.Key{TenantID: uuid.UUID{1}, RuleID: uuid.UUID{2}, VersionID: uuid.UUID{3}, NodeID: "decode", SourceSHA256: hash}
	var logs bytes.Buffer
	m, err := NewMetrics(prometheus.NewRegistry(), clock.Real(), slog.New(slog.NewJSONHandler(&logs, nil)), "r0", 2)
	require.NoError(t, err)
	var calls atomic.Int32
	resolver := ruleFunc(func(ctx context.Context, r *rulev1.ResolveRuleScriptRequest) (*rulev1.ResolveRuleScriptResponse, error) {
		calls.Add(1)
		upstream, _ := principal.Token(ctx)
		assert.Empty(t, upstream)
		dl, ok := ctx.Deadline()
		assert.True(t, ok)
		assert.LessOrEqual(t, time.Until(dl), time.Second)
		assert.Equal(t, k.TenantID.String(), r.GetTenantId())
		assert.Equal(t, k.VersionID.String(), r.GetVersionId())
		assert.Equal(t, k.RuleID.String(), r.GetRuleId())
		got := &rulev1.ResolveRuleScriptResponse{Source: code, SourceSha256: hex.EncodeToString(hash[:])}
		switch r.GetNodeId() {
		case "missing":
			return nil, errorx.NotFound("RULE_NOT_FOUND", "")
		case "outage":
			return nil, context.DeadlineExceeded
		case "empty":
			got.Source = ""
		case "digest":
			got.SourceSha256 = "wrong"
		case "body":
			got.Source += " "
		}
		return got, nil
	})
	s := NewRuleSources(clock.Real(), resolver, m, 16, 1<<20)
	ctx, cancel := context.WithTimeout(principal.WithToken(t.Context(), "upstream"), 800*time.Millisecond)
	defer cancel()
	for _, tc := range []struct {
		id   string
		want error
	}{
		{"decode", nil}, {"other", nil}, {"missing", biz.ErrScriptNotFound}, {"empty", biz.ErrCompileFailed}, {"digest", biz.ErrSourceMismatch}, {"body", biz.ErrSourceMismatch}, {"outage", biz.ErrUnavailable},
	} {
		k.NodeID = tc.id
		before := calls.Load()
		for range 2 {
			src, err := s.Load(ctx, k, biz.RuleTransform)
			require.ErrorIs(t, err, tc.want)
			if tc.want == nil {
				require.Equal(t, code, src.Code)
			}
		}
		expected := int32(1)
		if tc.id == "outage" {
			expected++
		}
		require.Equal(t, expected, calls.Load()-before)
	}
	k.SourceSHA256[0]++
	k.NodeID = "decode"
	_, err = s.Load(ctx, k, biz.RuleTransform)
	require.ErrorIs(t, err, biz.ErrSourceMismatch)
	_, err = s.Load(ctx, k, biz.Decode)
	require.ErrorIs(t, err, biz.ErrInvalidInput)
	_, err = s.Load(ctx, biz.Key{TenantID: k.TenantID, ProductID: k.RuleID, Version: 1}, biz.Decode)
	require.ErrorIs(t, err, biz.ErrInvalidInput)
	m.WorkerExit(k, biz.RuleTransform, biz.ReasonCrash, slog.String("stderr", "never_log"))
	require.NotContains(t, logs.String(), "never_log")
	require.Contains(t, logs.String(), k.RuleID.String())
}
