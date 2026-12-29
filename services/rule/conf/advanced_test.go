package conf

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdvancedRulesOptIn(t *testing.T) {
	require.False(t, DefaultConfig().AdvancedRules)
	path := filepath.Join(t.TempDir(), "rule.yaml")
	for _, tc := range []struct {
		name, file string
		env        []string
		want       bool
	}{
		{name: "legacy", file: "units: eval\n"},
		{name: "yaml", file: "advanced_rules: true\n", want: true},
		{name: "env", file: "advanced_rules: false\n", env: []string{"IOT_RULE_ADVANCED_RULES=true"}, want: true},
		{name: "disable", file: "advanced_rules: true\n", env: []string{"IOT_RULE_ADVANCED_RULES=false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte(tc.file), 0o600))
			c := freshConfig(t, "eval")
			require.NoError(t, load(&c, path, useEnv(tc.env...)))
			require.Equal(t, tc.want, c.AdvancedRules)
		})
	}
	c := freshConfig(t, "eval")
	require.Error(t, load(&c, "", useEnv("IOT_RULE_ADVANCED_RULES=invalid")))
}
