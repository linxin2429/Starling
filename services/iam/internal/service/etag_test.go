package service_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

func TestEtag(t *testing.T) {
	t.Parallel()
	assert.Equal(t, `"7"`, service.Etag(7))
	ifMatch := func(v string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs("if-match", v))
	}
	cases := []struct {
		name string
		ctx  context.Context
		etag string
		want int64
		err  error
	}{
		{"未携带", context.Background(), "", 0, nil},
		{"请求字段", context.Background(), service.Etag(3), 3, nil},
		{"不带引号", context.Background(), "4", 4, nil},
		{"弱 etag", context.Background(), `W/"5"`, 5, nil},
		{"if-match", ifMatch(`"6"`), "", 6, nil},
		{"请求字段优先", ifMatch(`"6"`), `"2"`, 2, nil},
		{"if-match 通配", ifMatch("*"), "", 0, nil},
		{"非法", context.Background(), "abc", 0, biz.ErrConflict},
		{"非正数", context.Background(), `"0"`, 0, biz.ErrConflict},
	}
	for _, c := range cases {
		got, err := service.ExpectedRevision(c.ctx, c.etag)
		if c.err != nil {
			require.ErrorIs(t, err, c.err, c.name)
			continue
		}
		require.NoError(t, err, c.name)
		assert.Equal(t, c.want, got, c.name)
	}
}
