package rollout_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/rollout"
)

const (
	first  = "0192ab12-7000-7bda-9123-012345678901"
	second = "0192ab12-7000-7bdb-9123-012345678902"
	third  = "0192ab12-7000-7bdc-9123-012345678903"
)

func TestGate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, env, internal, external string
		wantInternal, wantExternal    [3]bool
	}{
		{"默认禁用", "dev", "", "", [3]bool{}, [3]bool{}},
		{"只开第一户", "prod", first, "", [3]bool{true}, [3]bool{}},
		{"分批外发", "staging", second + "," + first, second, [3]bool{true, true}, [3]bool{false, true}},
		{"开发受控", "dev", "*", first, [3]bool{true, true, true}, [3]bool{true}},
		{"隔离测试", "test", "*", "*", [3]bool{true, true, true}, [3]bool{true, true, true}},
		{"回退", "prod", "", "", [3]bool{}, [3]bool{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rollout.Config{Internal: tc.internal, External: tc.external}
			require.NoError(t, c.Validate(tc.env))
			g, err := c.Compile(tc.env)
			require.NoError(t, err)
			for i, raw := range []string{first, second, third} {
				id := uuid.MustParse(raw)
				assert.Equal(t, tc.wantInternal[i], g.Internal(id))
				assert.Equal(t, tc.wantExternal[i], g.External(id))
			}
			assert.False(t, g.Internal(uuid.Nil))
			assert.False(t, g.External(uuid.Nil))
		})
	}
}

func TestRejectInvalid(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, env, internal, external string }{
		{"未知环境", "DEV", first, ""},
		{"未指定环境", "", "", ""},
		{"预发布通配", "staging", "*", ""},
		{"生产通配", "prod", "*", "*"},
		{"外发通配", "prod", first, "*"},
		{"超出内部清单", "dev", first, "*"},
		{"外发越界", "prod", first, first + "," + second},
		{"无内部授权", "prod", "", first},
		{"内部重复", "prod", first + "," + first, ""},
		{"外部重复", "dev", "*", first + "," + first},
		{"首尾空格", "test", " " + first, ""},
		{"空元素", "test", first + "," + "," + second, ""},
		{"大小写", "dev", strings.ToUpper(first), ""},
		{"零值", "dev", uuid.Nil.String(), ""},
		{"星号混排", "dev", first + ",*", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rollout.Config{Internal: tc.internal, External: tc.external}
			require.Error(t, c.Validate(tc.env))
			g, err := c.Compile(tc.env)
			require.Error(t, err)
			assert.Equal(t, rollout.Gate{}, g)
			assert.False(t, g.Internal(uuid.MustParse(first)))
			assert.False(t, g.External(uuid.MustParse(first)))
		})
	}
}

func FuzzRollout(f *testing.F) {
	f.Add("prod", first+","+second, second)
	f.Add("dev", "*", first)
	f.Add("test", "*", "*")
	f.Add("prod", "*", "")
	f.Fuzz(func(t *testing.T, env, internal, external string) {
		g, err := (rollout.Config{Internal: internal, External: external}).Compile(env)
		if err != nil {
			require.Equal(t, rollout.Gate{}, g)
			return
		}
		for _, id := range []uuid.UUID{uuid.MustParse(first), uuid.MustParse(second), uuid.MustParse(third), uuid.Nil} {
			if g.External(id) && (!g.Internal(id) || id == uuid.Nil) {
				t.Fatal("外部授权范围越界")
			}
			if env == "prod" || env == "staging" {
				if g.Internal(id) && !strings.Contains(internal, id.String()) || g.External(id) && !strings.Contains(external, id.String()) {
					t.Fatal("未经显式放行的租户")
				}
			}
		}
	})
}
