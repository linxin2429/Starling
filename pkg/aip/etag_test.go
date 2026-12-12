package aip_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestEtag(t *testing.T) {
	t.Parallel()
	assert.Equal(t, `"7"`, aip.Etag(7))
	ifMatch := func(v string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs("if-match", v))
	}
	tests := []struct {
		name    string
		ctx     context.Context
		etag    string
		want    int64
		wantErr bool
	}{
		{"absent", context.Background(), "", 0, false},
		{"request_field", context.Background(), aip.Etag(3), 3, false},
		{"unquoted", context.Background(), "4", 4, false},
		{"weak", context.Background(), `W/"5"`, 5, false},
		{"if_match", ifMatch(`"6"`), "", 6, false},
		{"request_field_wins", ifMatch(`"6"`), `"2"`, 2, false},
		{"if_match_wildcard", ifMatch("*"), "", 0, false},
		{"invalid", context.Background(), "abc", 0, true},
		{"non_positive", context.Background(), `"0"`, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := aip.ExpectedRevision(tt.ctx, tt.etag)
			if tt.wantErr {
				require.ErrorIs(t, err, aip.ErrConflict)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestErrConflictMatchesServiceSentinel：与服务中同 reason 的哨兵按 errors.Is 判等，code 与消息相同。
func TestErrConflictMatchesServiceSentinel(t *testing.T) {
	t.Parallel()
	svc := errorx.Aborted(errorx.ReasonConflict, "资源已被修改，请刷新后重试")
	require.ErrorIs(t, aip.ErrConflict, svc)
	assert.Equal(t, svc.Code(), aip.ErrConflict.Code())
	assert.Equal(t, svc.Message(), aip.ErrConflict.Message())
}
