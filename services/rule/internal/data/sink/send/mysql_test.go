package send

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 无网络的 database/sql 会话，逐个核对完整语句、绑定参数和事务结果。
type mysqlScript struct {
	t                                        *testing.T
	m                                        *biz.Material
	insert, commit, rollback                 error
	row                                      driver.Value
	inserted, queried, committed, rolledBack bool
}

func (s *mysqlScript) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (*mysqlScript) Driver() driver.Driver                          { return nil }
func (*mysqlScript) Prepare(string) (driver.Stmt, error)            { return nil, driver.ErrSkip }
func (*mysqlScript) Close() error                                   { return nil }
func (s *mysqlScript) Begin() (driver.Tx, error)                    { return s, nil }
func (s *mysqlScript) Commit() error                                { s.committed = true; return s.commit }

func (s *mysqlScript) Rollback() error { s.rolledBack = true; return s.rollback }

func (s *mysqlScript) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s.inserted = true
	require.True(s.t, strings.HasPrefix(query, "INSERT INTO `daily` "))
	require.NotContains(s.t, query, s.m.TargetID)
	require.Len(s.t, args, 6)
	require.Equal(s.t, s.m.TargetID, args[0].Value)
	require.Equal(s.t, s.m.ActionID, args[1].Value)
	require.Equal(s.t, digest(s.m), args[2].Value)
	return driver.RowsAffected(1), s.insert
}

func (s *mysqlScript) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s.queried = true
	if s.m.Purpose == biz.ProbeOnly {
		require.Contains(s.t, query, "engine='InnoDB'")
		require.Contains(s.t, query, "STRICT_TRANS_TABLES")
		require.Contains(s.t, query, "non_unique=0")
		require.Len(s.t, args, 3)
	} else {
		require.Equal(s.t, "SELECT payload_digest FROM `daily` WHERE target_id=? AND message_id=?", query)
		require.Len(s.t, args, 2)
	}
	return s, nil
}
func (*mysqlScript) Columns() []string { return []string{"value"} }
func (s *mysqlScript) Next(dst []driver.Value) error {
	if s.row == nil {
		return io.EOF
	}
	dst[0], s.row = s.row, nil
	return nil
}

func (s *mysqlScript) open() *sql.Conn {
	db := sql.OpenDB(s)
	s.t.Cleanup(func() { require.NoError(s.t, db.Close()) })
	conn, err := db.Conn(s.t.Context())
	require.NoError(s.t, err)
	s.t.Cleanup(func() { require.NoError(s.t, conn.Close()) })
	return conn
}

func TestMySQLTransactions(t *testing.T) {
	duplicate := &mysql.MySQLError{Number: 1062}
	broken := errors.New("response lost")
	for _, tc := range []struct {
		purpose                  string
		insert, commit, rollback error
		row                      string
		want                     string
	}{
		{biz.Send, nil, nil, nil, "", biz.Confirmed},
		{biz.Send, duplicate, nil, nil, "match", biz.Confirmed},
		{biz.Send, duplicate, nil, nil, "", biz.Rejected},
		{biz.Send, duplicate, nil, nil, "conflict", biz.Conflict},
		{biz.Send, broken, nil, nil, "", biz.Rejected},
		{biz.Send, broken, nil, broken, "", biz.Ambiguous},
		{biz.Send, nil, broken, nil, "", biz.Ambiguous},
		{biz.Query, nil, nil, nil, "", biz.Absent},
		{biz.Query, nil, nil, nil, "match", biz.Confirmed},
	} {
		a := testAttempt(biz.MySQL, tc.purpose)
		s := &mysqlScript{t: t, m: a.m, insert: tc.insert, commit: tc.commit, rollback: tc.rollback}
		if tc.row == "match" {
			s.row = digest(a.m)
		} else if tc.row != "" {
			s.row = tc.row
		}
		out := a.mysqlTransaction(t.Context(), s.open())
		require.Equal(t, tc.want, out.Kind)
		require.Equal(t, tc.purpose == biz.Send, s.inserted)
		require.Equal(t, tc.purpose == biz.Query || errors.Is(tc.insert, duplicate), s.queried)
		require.NotEqual(t, s.committed, s.rolledBack)
	}
	for verified, expected := range map[bool]string{true: biz.Confirmed, false: biz.Rejected} {
		a := testAttempt(biz.MySQL, biz.ProbeOnly)
		s := &mysqlScript{t: t, m: a.m, row: verified}
		require.Equal(t, expected, mysqlProbe(t.Context(), s.open(), "daily").Kind)
	}
	a := testAttempt(biz.MySQL, biz.Send)
	a.m.Config.Table = "outside.table"
	s := &mysqlScript{t: t, m: a.m}
	require.Equal(t, biz.Rejected, a.mysqlTransaction(t.Context(), s.open()).Kind)
	require.False(t, s.inserted)
}
