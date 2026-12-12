package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func newLogPager(t *testing.T) *pagination.Pager {
	t.Helper()
	p, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	return p
}

func TestLogPageToken(t *testing.T) {
	t.Parallel()
	p := newLogPager(t)
	hash := logPageHash(auditLogCollection, logSvcTenant, []string{"a", "b"})
	w := biz.TimeWindow{
		From: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC),
	}
	at := time.Date(2026, 11, 1, 12, 0, 0, 123456000, time.UTC)
	last := biz.LogCursor{CreatedAt: at, ID: idgen.NewV7At(at)}

	// 首页：规范化页大小，位置为 nil。
	for size, want := range map[int32]int{0: 20, 7: 7, 501: 500} {
		got, pos, err := resolveLogPage(p, size, "", hash)
		require.NoError(t, err)
		assert.Equal(t, want, got)
		assert.Nil(t, pos)
	}
	_, _, err := resolveLogPage(p, -1, "", hash)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	// 往返：窗口与游标原样还原（UTC，微秒精度）。
	tok, err := nextLogPage(p, w, last, hash)
	require.NoError(t, err)
	size, pos, err := resolveLogPage(p, 5, tok, hash)
	require.NoError(t, err)
	assert.Equal(t, 5, size)
	assert.Equal(t, &biz.LogPosition{Window: w, After: last}, pos)

	// 条件摘要不同（过滤、租户、集合）、被篡改或格式非法的令牌一律 field.page_token。
	assertTokenErr := func(token, hash, msg string) {
		t.Helper()
		_, _, err := resolveLogPage(p, 0, token, hash)
		assert.ErrorIs(t, err, pagination.ErrInvalidPageToken, msg)
	}
	assertTokenErr(tok, logPageHash(auditLogCollection, logSvcTenant, []string{"a", "c"}), "过滤不同")
	assertTokenErr(tok, logPageHash(auditLogCollection, logSvcOther, []string{"a", "b"}), "租户不同")
	assertTokenErr(tok, logPageHash(loginLogCollection, logSvcTenant, []string{"a", "b"}), "集合不同")
	tampered := []byte(tok)
	tampered[len(tampered)/2] ^= 1
	assertTokenErr(string(tampered), hash, "篡改")
	assertTokenErr("not-a-token", hash, "格式非法")

	enc := func(tk pagination.Token) string {
		s, err := p.Codec().Encode(tk, hash)
		require.NoError(t, err)
		return s
	}
	ts := "2026-11-01T00:00:00Z"
	id := uuid.NewString()
	assertTokenErr(enc(pagination.Token{Offset: 20}), hash, "offset 令牌")
	assertTokenErr(enc(pagination.Token{Offset: 1, Keyset: []string{ts, ts, ts, id}}), hash, "带 offset 的键集")
	assertTokenErr(enc(pagination.Token{Keyset: []string{ts, ts, id}}), hash, "键集长度不符")
	assertTokenErr(enc(pagination.Token{Keyset: []string{ts, "x", ts, id}}), hash, "时间非法")
	assertTokenErr(enc(pagination.Token{Keyset: []string{ts, ts, ts, "x"}}), hash, "ID 非法")
}
