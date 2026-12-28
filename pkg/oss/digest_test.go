package oss

import (
	"crypto/sha256"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDigest(t *testing.T) {
	t.Parallel()
	b, _ := newTestBucket(t, nil, nil)
	key := mustKey(t, "a.csv")
	chunked := mustKey(t, "chunked")
	for _, tc := range []struct {
		name    string
		key     Key
		limit   int64
		body    string
		failure error
	}{
		{"内容长度等于上限", key, 10, "0123456789", nil},
		{"分块传输无长度", chunked, 20, "01234567890123456789", nil},
		{"上限无溢出", chunked, math.MaxInt64, "01234567890123456789", nil},
		{"头超限", key, 9, "", ErrTooLarge},
		{"流超限", chunked, 19, "", ErrTooLarge},
		{"不存在", mustKey(t, "missing"), 100, "", ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := b.Digest(t.Context(), tc.key, tc.limit)
			require.ErrorIs(t, err, tc.failure)
			if err != nil {
				require.Zero(t, got)
				return
			}
			require.Equal(t, sha256.Sum256([]byte(tc.body)), got)
		})
	}
	_, err := b.Digest(t.Context(), Key{}, 10)
	require.Error(t, err)
	_, err = b.Digest(t.Context(), key, 0)
	require.Error(t, err)
}
