package tdx

import (
	"container/list"
	"context"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/taosdata/driver-go/v3/common"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
	"github.com/taosdata/driver-go/v3/ws/unified"
)

// writeConn 是一条写连接（ws/unified 客户端）的抽象，便于单元测试替换。
type writeConn interface {
	// prepare 初始化一个 STMT2 句柄并 prepare 语句。
	prepare(sql string) (writeStmt, error)
	// alive 表示连接仍可使用。
	alive() bool
	// close 关闭连接。
	close()
}

// writeStmt 是已 prepare 的 STMT2 写语句。
type writeStmt interface {
	// fields 返回待绑定列的元数据（不含表名与标签）。
	fields() ([]*commonstmt.StmtField, error)
	// exec 绑定数据并执行，返回服务端报告的受影响行数。
	exec(data []*commonstmt.TaosStmt2BindData) (int, error)
	// close 释放语句。
	close()
}

// dialFunc 为指定的库建立一条写连接。
type dialFunc func(db string) (writeConn, error)

// unifiedDialer 返回基于 ws/unified 的拨号函数。连接带默认库：STMT2 的 INSERT INTO ? 需要库上下文，
// 自动重连后驱动用同一配置重新握手，库上下文不会丢失。WebSocket 握手使用 Config.DialTimeout。
func unifiedDialer(cfg Config) dialFunc {
	return func(db string) (writeConn, error) {
		cl, err := unified.NewClient(unifiedConfig(cfg, db), "/ws", unified.WithDialFunc(wsDial(cfg)))
		if err != nil {
			return nil, err
		}
		if err := cl.Connect(); err != nil {
			cl.Close()
			return nil, err
		}
		return &unifiedConn{c: cl}, nil
	}
}

// wsDial 返回握手超时为 cfg.DialTimeout 的 WebSocket 拨号函数（其余参数与驱动默认值一致）。
func wsDial(cfg Config) unified.DialFunc {
	d := common.DefaultDialer
	d.HandshakeTimeout = cfg.DialTimeout
	d.EnableCompression = cfg.Compression
	return func(endpoint string) (*websocket.Conn, error) {
		conn, resp, err := d.Dial(endpoint, nil)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if err != nil {
			return nil, err
		}
		conn.EnableWriteCompression(d.EnableCompression)
		return conn, nil
	}
}

type unifiedConn struct{ c *unified.Client }

func (u *unifiedConn) prepare(sql string) (writeStmt, error) {
	st, err := u.c.InitStmt(0)
	if err != nil {
		return nil, err
	}
	if err := st.Prepare(0, sql); err != nil {
		_ = st.Close(0)
		return nil, err
	}
	return &unifiedStmt{s: st}, nil
}

func (u *unifiedConn) alive() bool { return !u.c.IsClosed() }
func (u *unifiedConn) close()      { u.c.Close() }

type unifiedStmt struct{ s *unified.Stmt }

func (u *unifiedStmt) fields() ([]*commonstmt.StmtField, error) { return u.s.ColFields() }

func (u *unifiedStmt) exec(data []*commonstmt.TaosStmt2BindData) (int, error) {
	if err := u.s.Bind(data); err != nil {
		return 0, err
	}
	return u.s.Exec(0)
}

func (u *unifiedStmt) close() { _ = u.s.Close(0) }

// cachedStmt 是会话中缓存的语句及其列元数据。
type cachedStmt struct {
	sql    string
	stmt   writeStmt
	fields []*commonstmt.StmtField
	elem   *list.Element
}

// session 是一条写连接及其语句缓存。同一时刻只被一个写入持有，因此无需加锁。
type session struct {
	conn     writeConn
	maxStmts int
	stmts    map[string]*cachedStmt
	lru      *list.List // 前端为最近使用
}

func newSession(conn writeConn, maxStmts int) *session {
	return &session{conn: conn, maxStmts: maxStmts, stmts: make(map[string]*cachedStmt), lru: list.New()}
}

// stmt 返回 SQL 对应的语句；缓存中没有时 prepare 新语句。fresh 表示本次新 prepare。
func (s *session) stmt(sql string) (cs *cachedStmt, fresh bool, err error) {
	if cs, ok := s.stmts[sql]; ok {
		s.lru.MoveToFront(cs.elem)
		return cs, false, nil
	}
	st, err := s.conn.prepare(sql)
	if err != nil {
		return nil, true, err
	}
	fields, err := st.fields()
	if err != nil {
		st.close()
		return nil, true, err
	}
	cs = &cachedStmt{sql: sql, stmt: st, fields: fields}
	cs.elem = s.lru.PushFront(cs)
	s.stmts[sql] = cs
	for s.lru.Len() > s.maxStmts {
		oldest, ok := s.lru.Back().Value.(*cachedStmt)
		if !ok {
			break
		}
		s.drop(oldest.sql)
	}
	return cs, true, nil
}

// drop 关闭并移除缓存的语句。执行失败后的语句可能处于粘滞错误状态（实测：值超长后同一语句的后续执行持续失败），必须丢弃。
func (s *session) drop(sql string) {
	cs, ok := s.stmts[sql]
	if !ok {
		return
	}
	cs.stmt.close()
	s.lru.Remove(cs.elem)
	delete(s.stmts, sql)
}

// close 关闭全部语句与连接。
func (s *session) close() {
	for sql := range s.stmts {
		s.drop(sql)
	}
	s.conn.close()
}

// writePool 是单个库的写会话池。槽位数固定，空槽（nil）在取用时才建立连接。
type writePool struct {
	db       string
	maxStmts int
	dial     dialFunc
	slots    chan *session
	done     chan struct{}
	once     sync.Once
}

func newWritePool(db string, size, maxStmts int, dial dialFunc) *writePool {
	p := &writePool{
		db: db, maxStmts: maxStmts, dial: dial,
		slots: make(chan *session, size),
		done:  make(chan struct{}),
	}
	for range size {
		p.slots <- nil
	}
	return p
}

// acquire 取得一个会话；没有空闲会话时等待，ctx 取消或池关闭时返回错误。
func (p *writePool) acquire(ctx context.Context) (*session, error) {
	select {
	case <-p.done:
		return nil, ErrClosed
	default:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, ErrClosed
	case s := <-p.slots:
		if p.isClosed() {
			if s != nil {
				s.close()
			}
			p.slots <- nil
			return nil, ErrClosed
		}
		if s != nil && s.conn.alive() {
			return s, nil
		}
		if s != nil {
			s.close()
		}
		conn, err := p.dial(p.db)
		if err != nil {
			p.slots <- nil
			return nil, err
		}
		return newSession(conn, p.maxStmts), nil
	}
}

// release 归还会话；broken 为 true 时关闭连接并归还空槽，下次取用时重建。
func (p *writePool) release(s *session, broken bool) {
	if broken || !s.conn.alive() {
		s.close()
		s = nil
	}
	if p.isClosed() && s != nil {
		s.close()
		s = nil
	}
	p.slots <- s
}

func (p *writePool) isClosed() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// close 关闭池：拒绝新的取用，并关闭全部空闲会话；进行中的会话在归还时关闭。
func (p *writePool) close() {
	p.once.Do(func() { close(p.done) })
	for {
		select {
		case s := <-p.slots:
			if s != nil {
				s.close()
			}
		default:
			return
		}
	}
}
