package tdx

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionStatementCacheLRU(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(16)}
	conn, err := w.dial("iot_d90")
	require.NoError(t, err)
	s := newSession(conn, 2)

	_, fresh, err := s.stmt("a")
	require.NoError(t, err)
	assert.True(t, fresh)
	_, fresh, err = s.stmt("a")
	require.NoError(t, err)
	assert.False(t, fresh, "命中缓存")
	_, _, err = s.stmt("b")
	require.NoError(t, err)
	_, _, err = s.stmt("a") // a 变为最近使用
	require.NoError(t, err)
	_, _, err = s.stmt("c") // 淘汰最久未用的 b
	require.NoError(t, err)
	assert.Len(t, s.stmts, 2)
	assert.Contains(t, s.stmts, "a")
	assert.NotContains(t, s.stmts, "b")

	s.drop("missing") // 不存在时无副作用
	w.prepErr = []error{taosErr(0x2602, "Invalid column name")}
	_, fresh, err = s.stmt("d")
	require.Error(t, err)
	assert.True(t, fresh)
	s.close()
	assert.Empty(t, s.stmts)
	assert.False(t, conn.alive())
}

func TestWritePoolClose(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{}
	p := newWritePool("iot_d90", 1, 4, w.dial)
	s, err := p.acquire(t.Context(), "stmt")
	require.NoError(t, err)
	p.close()
	p.close() // 幂等
	_, err = p.acquire(t.Context(), "stmt")
	require.ErrorIs(t, err, ErrClosed)
	p.release(s, false) // 关闭后归还：连接被关闭
	assert.False(t, s.conn.alive())
	_, err = p.acquire(t.Context(), "stmt")
	require.ErrorIs(t, err, ErrClosed)
}
