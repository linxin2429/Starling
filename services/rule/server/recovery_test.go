package server

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceRecoveryArguments(t *testing.T) {
	digest := strings.Repeat("0a", 32)
	for _, tt := range []struct {
		name, action string
		opts         recoveryOptions
		want         string
	}{
		{"inspect", "inspect", recoveryOptions{}, ""},
		{"apply", "apply", recoveryOptions{digest, "ops-1"}, ""},
		{"inspect is read only", "inspect", recoveryOptions{digest: digest}, "inspect 不接受"},
		{"digest required", "apply", recoveryOptions{operator: "ops-1"}, "--expect"},
		{"digest truncated", "apply", recoveryOptions{digest[:12], "ops-1"}, "--expect"},
		{"operator required", "apply", recoveryOptions{digest: digest}, "--operator"},
		{"operator charset", "apply", recoveryOptions{digest, "ops\n1"}, "--operator"},
		{"unknown", "reset", recoveryOptions{}, "仅支持"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.opts.check(tt.action)
			if tt.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.want)
		})
	}
}
