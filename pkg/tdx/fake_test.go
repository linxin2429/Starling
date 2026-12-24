package tdx

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
	taoserrors "github.com/taosdata/driver-go/v3/errors"
)

// 本文件提供单元测试用的替身：脚本化的 database/sql 驱动与写连接。

// taosErr 构造服务端错误。
func taosErr(code int32, msg string) error {
	return &taoserrors.TaosError{Code: code, ErrStr: msg}
}

// fakeResult 是脚本化的查询结果。
type fakeResult struct {
	cols []string
	rows [][]driver.Value
	err  error
}

// fakeDB 记录执行过的语句，并按语句前缀返回脚本化的结果。
type fakeDB struct {
	mu       sync.Mutex
	execs    []string
	queries  []string
	execErr  map[string]error      // 语句包含 key 时返回该错误
	results  map[string]fakeResult // 语句包含 key 时返回该结果
	pingErr  error
	execHook func(query string) error
}

func newFakeDB() *fakeDB {
	return &fakeDB{execErr: map[string]error{}, results: map[string]fakeResult{}}
}

func (f *fakeDB) Connect(context.Context) (driver.Conn, error) { return &fakeConn{db: f}, nil }
func (f *fakeDB) Driver() driver.Driver                        { return fakeDriver{} }

func (f *fakeDB) execLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.execs...)
}

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("不支持") }

type fakeConn struct{ db *fakeDB }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("不支持 prepare") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("不支持事务") }

func (c *fakeConn) Ping(context.Context) error { return c.db.pingErr }

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	c.db.execs = append(c.db.execs, query)
	hook := c.db.execHook
	var err error
	for k, e := range c.db.execErr {
		if strings.Contains(query, k) {
			err = e
		}
	}
	c.db.mu.Unlock()
	if hook != nil {
		if herr := hook(query); herr != nil {
			return nil, herr
		}
	}
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

func (c *fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.queries = append(c.db.queries, query)
	for k, r := range c.db.results {
		if strings.Contains(query, k) {
			if r.err != nil {
				return nil, r.err
			}
			return &fakeRows{cols: r.cols, rows: r.rows}, nil
		}
	}
	return &fakeRows{cols: []string{"x"}}, nil
}

type fakeRows struct {
	cols []string
	rows [][]driver.Value
	i    int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

// fakeWriter 是脚本化的写连接工厂。
type fakeWriter struct {
	mu        sync.Mutex
	dials     int
	dialErr   error
	prepares  int
	prepErr   []error // 依次用于各次 prepare
	execErr   []error // 依次用于各次 exec
	execs     [][]*commonstmt.TaosStmt2BindData
	fields    []*commonstmt.StmtField
	dead      bool
	closedCnt int
	blockExec chan struct{} // 非 nil 时 exec 阻塞，直到连接被关闭
	blockOnce sync.Once
}

func (f *fakeWriter) dial(string) (writeConn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dials++
	if f.dialErr != nil {
		return nil, f.dialErr
	}
	return &fakeWConn{w: f}, nil
}

func (f *fakeWriter) setFields(fields []*commonstmt.StmtField) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fields = fields
}

func (f *fakeWriter) execCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.execs)
}

type fakeWConn struct {
	w      *fakeWriter
	closed bool
}

func (c *fakeWConn) prepare(string) (writeStmt, error) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	c.w.prepares++
	if len(c.w.prepErr) > 0 {
		err := c.w.prepErr[0]
		c.w.prepErr = c.w.prepErr[1:]
		if err != nil {
			return nil, err
		}
	}
	return &fakeWStmt{w: c.w, flds: c.w.fields}, nil
}

func (c *fakeWConn) alive() bool {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	return !c.closed && !c.w.dead
}

func (c *fakeWConn) close() {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	c.closed = true
	c.w.closedCnt++
	if c.w.blockExec != nil {
		c.w.blockOnce.Do(func() { close(c.w.blockExec) })
	}
}

type fakeWStmt struct {
	w    *fakeWriter
	flds []*commonstmt.StmtField
}

func (s *fakeWStmt) fields() ([]*commonstmt.StmtField, error) { return s.flds, nil }

func (s *fakeWStmt) exec(data []*commonstmt.TaosStmt2BindData) (int, error) {
	s.w.mu.Lock()
	block := s.w.blockExec
	s.w.mu.Unlock()
	if block != nil {
		<-block
		return 0, errors.New("websocket closed")
	}
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	if len(s.w.execErr) > 0 {
		err := s.w.execErr[0]
		s.w.execErr = s.w.execErr[1:]
		if err != nil {
			return 0, err
		}
	}
	s.w.execs = append(s.w.execs, data)
	n := 0
	for _, d := range data {
		if len(d.Cols) > 0 {
			n += len(d.Cols[0])
		}
	}
	return n, nil
}

func (s *fakeWStmt) close() {}

// newTestClient 用替身组装客户端。
func newTestClient(t *testing.T, deps Deps, db *fakeDB, w *fakeWriter) *Client {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Endpoints = []string{"127.0.0.1:6041"}
	cfg.User = "root"
	cfg.WriteConnsPerDB = 1 // 单连接使语句缓存行为确定；多连接见 TestWriteBatchConcurrent
	cfg.MaxStmtsPerConn = 2
	c, err := newInjectedClient(cfg, deps, db, w.dial)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// newInjectedClient 注入假数据库和写连接拨号函数，复用正常的连接池与指标装配。
func newInjectedClient(cfg Config, deps Deps, connector driver.Connector, dial dialFunc) (*Client, error) {
	engine, err := newQueryEngine(cfg, deps, connector)
	if err != nil {
		return nil, err
	}
	return newClient(cfg, engine, dial), nil
}
