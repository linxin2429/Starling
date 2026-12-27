package data

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

func TestScriptRunnerErrors(t *testing.T) {
	t.Parallel()
	busy := errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "private").WithMetadata("retry_after_ms", "42", "secret", "private")
	for _, tc := range []struct {
		name  string
		cause error
		want  string
	}{
		{"busy", busy, errorx.ReasonRateLimited},
		{"invalid", errorx.InvalidField("source", "private"), errorx.ReasonInternal},
		{"pool", fmt.Errorf("private: %w", scriptclient.ErrPoolUnavailable), errorx.ReasonUnavailable},
		{"other", errors.New("private"), errorx.ReasonUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := scriptRunnerError(tc.cause)
			assert.Equal(t, tc.want, errorx.ReasonOf(err))
			assert.NotContains(t, err.Error(), "private")
			meta := errorx.From(err).Metadata()
			if tc.name == "busy" {
				assert.Equal(t, map[string]string{"retry_after_ms": "42"}, meta)
			} else {
				assert.Empty(t, meta)
			}
		})
	}
}

func TestScriptRunnerOutcomes(t *testing.T) {
	t.Parallel()
	for code := range scriptv1.ScriptOutput_Status_name {
		for function := range scriptv1.RunDraftScriptRequest_Function_name {
			fn := scriptv1.RunDraftScriptRequest_Function(function)
			got := scriptResult(scriptclient.DraftResult{
				Output:   scriptclient.Output{Status: scriptv1.ScriptOutput_Status(code), Data: []byte("binary"), ErrorMessage: "safe"},
				Duration: 2 * time.Microsecond, ImplementedFunctions: []scriptv1.RunDraftScriptRequest_Function{fn},
			})
			require.Equal(t, code, got.Outcome)
			assert.Equal(t, []biz.ScriptFunction{biz.ScriptFunction(function)}, got.Functions)
			assert.Equal(t, 2*time.Microsecond, got.Duration)
			assert.Equal(t, "safe", got.ErrorMessage)
			assert.Equal(t, "binary", string(got.Data))
		}
	}
}
