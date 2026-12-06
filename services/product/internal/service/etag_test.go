package service_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

func TestEtag(t *testing.T) {
	t.Parallel()
	assert.Equal(t, `"7"`, service.Etag(7))
	ifMatch := func(v string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs("if-match", v))
	}
	tests := []struct {
		name string
		ctx  context.Context
		etag string
		want int64
		err  error
	}{
		{"absent", context.Background(), "", 0, nil},
		{"request_field", context.Background(), service.Etag(3), 3, nil},
		{"unquoted", context.Background(), "4", 4, nil},
		{"weak", context.Background(), `W/"5"`, 5, nil},
		{"if_match", ifMatch(`"6"`), "", 6, nil},
		{"request_field_wins", ifMatch(`"6"`), `"2"`, 2, nil},
		{"if_match_wildcard", ifMatch("*"), "", 0, nil},
		{"invalid", context.Background(), "abc", 0, biz.ErrConflict},
		{"non_positive", context.Background(), `"0"`, 0, biz.ErrConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := service.ExpectedRevision(tt.ctx, tt.etag)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
