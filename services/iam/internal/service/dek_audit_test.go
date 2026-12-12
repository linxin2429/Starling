package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestRegisterDEKAudit(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterDEKAudit(c)
	tests := []struct {
		name string
		in   *biz.DEKRewrapResult
		want map[string]any
	}{
		{
			name: "成功",
			in:   &biz.DEKRewrapResult{KEKVersion: 2, Rewrapped: 7, OrphansDeleted: 1},
			want: map[string]any{"kek_version": 2.0, "rewrapped": 7.0, "orphans_deleted": 1.0, "failed": false},
		},
		{
			name: "失败且未读取到 KEK 版本",
			in:   &biz.DEKRewrapResult{OrphansDeleted: 3, Failed: true, Error: "清理孤儿 DEK 失败"},
			want: map[string]any{"rewrapped": 0.0, "orphans_deleted": 3.0, "failed": true, "error": "清理孤儿 DEK 失败"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, err := c.Encode(tt.in)
			require.NoError(t, err)
			// 经 pkg/audit 脱敏后原样保留（Struct 不含敏感字段注解）。
			red, err := audit.Redact(m)
			require.NoError(t, err)
			s, ok := m.(*structpb.Struct)
			require.True(t, ok)
			assert.Equal(t, tt.want, s.AsMap())
			assert.Equal(t, tt.want, red.AsMap())
		})
	}
}
