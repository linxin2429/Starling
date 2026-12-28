//go:build integration

package send

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func startMySQL(t *testing.T, m *biz.Material) *mysql.Config {
	t.Helper()
	trust := newBrokerTrust(t)
	cert, key := trust.issue(t, m.Config.Host, x509.ExtKeyUsageServerAuth, false)
	d := startDatabase(t, "mysql:8.4.6", "3306/tcp",
		testcontainers.WithEnv(map[string]string{
			"MYSQL_ROOT_PASSWORD": rand.Text(), "MYSQL_USER": m.Credential.Login,
			"MYSQL_PASSWORD": string(m.Credential.Secret), "MYSQL_DATABASE": m.Config.Database,
		}),
		testcontainers.WithFiles(brokerFile("/mysql-ca.pem", brokerPEM(trust.ca.Raw)),
			brokerFile("/mysql-cert.pem", cert), brokerFile("/mysql-key.pem", key)),
		testcontainers.WithCmd("--ssl-ca=/mysql-ca.pem", "--ssl-cert=/mysql-cert.pem", "--ssl-key=/mysql-key.pem",
			"--require-secure-transport=ON"),
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second,
			wait.ForListeningPort("3306/tcp").WithStartupTimeout(90*time.Second)))
	cfg, err := databaseAttempt(m, biz.Send).mysqlConfig(t.Context())
	require.NoError(t, err)
	require.False(t, cfg.TLS.InsecureSkipVerify)
	require.Equal(t, m.Config.Host, cfg.TLS.ServerName)
	cfg.TLS.RootCAs = trust.roots
	cfg.Addr = d.endpoint
	cfg.DialFunc = d.client.Dialer().DialContext
	cfg.ParseTime = true
	return cfg
}

func mysqlConnection(t *testing.T, driverConn driver.Connector) *sql.Conn {
	t.Helper()
	db := sql.OpenDB(driverConn)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func TestMySQLInnoDBTransactions(t *testing.T) {
	ctx := t.Context()
	m := testAttempt(biz.MySQL, biz.Send).m
	cfg := startMySQL(t, m)
	connector, err := mysql.NewConnector(cfg)
	require.NoError(t, err)
	conn := mysqlConnection(t, connector)
	_, err = conn.ExecContext(ctx, `CREATE TABLE daily (
		target_id CHAR(36) NOT NULL, message_id CHAR(36) NOT NULL, payload_digest CHAR(64) NOT NULL,
		payload BLOB NOT NULL, signature VARCHAR(128) NOT NULL,event_time DATETIME(6) NOT NULL,
		PRIMARY KEY(target_id,message_id)) ENGINE=InnoDB`)
	require.NoError(t, err)
	require.Equal(t, biz.Confirmed, mysqlProbe(ctx, conn, m.Config.Table).Kind)
	_, err = conn.ExecContext(ctx, "CREATE TABLE incomplete (message_id CHAR(36)) ENGINE=InnoDB")
	require.NoError(t, err)
	require.Equal(t, biz.Rejected, mysqlProbe(ctx, conn, "incomplete").Kind)
	apply := func(input *biz.Material, purpose string) biz.Outcome {
		return databaseAttempt(input, purpose).mysqlTransaction(ctx, conn)
	}
	require.Equal(t, biz.Absent, apply(m, biz.Query).Kind)
	require.Equal(t, biz.Confirmed, apply(m, biz.Send).Kind)
	require.Equal(t, biz.Confirmed, apply(m, biz.Send).Kind)
	require.Equal(t, biz.Confirmed, apply(m, biz.Query).Kind)
	mismatch := *m
	mismatch.Digest[0] ^= 1
	require.Equal(t, biz.Conflict, apply(&mismatch, biz.Query).Kind)
	// 额外唯一约束的 1062 不能被误认为同一业务键已经成功。
	_, err = conn.ExecContext(ctx, "CREATE UNIQUE INDEX by_digest ON daily(payload_digest)")
	require.NoError(t, err)
	second := *m
	second.ActionID = idgen.NewString()
	require.Equal(t, biz.Rejected, apply(&second, biz.Send).Kind)
	require.Equal(t, biz.Absent, apply(&second, biz.Query).Kind)
	_, err = conn.ExecContext(ctx, "DROP INDEX by_digest ON daily")
	require.NoError(t, err)
	checkMySQLRow(t, conn, m)
	discardCommitReply(t, cfg, &second)
	require.Equal(t, biz.Confirmed, apply(&second, biz.Query).Kind)
	checkMySQLRow(t, conn, &second)
	var count int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM daily").Scan(&count))
	require.Equal(t, 2, count)
	second.Config.Table = "incomplete"
	require.Equal(t, biz.Rejected, apply(&second, biz.Send).Kind)
}

func checkMySQLRow(t *testing.T, conn *sql.Conn, m *biz.Material) {
	t.Helper()
	var got document
	var at time.Time
	err := conn.QueryRowContext(t.Context(), `SELECT target_id,message_id,payload_digest,payload,signature,event_time
		FROM daily WHERE target_id=? AND message_id=?`, m.TargetID, m.ActionID).Scan(
		&got.Target, &got.ID, &got.Digest, &got.Payload, &got.Signature, &at)
	require.NoError(t, err)
	got.EventMillis = at.UnixMilli()
	checkSinkDocument(t, m, got)
}

// 只在驱动真正调用 COMMIT 时启用丢包，确保握手、参数绑定和 INSERT 确认正常。
// TLS 下无需解析握手或业务密文。等数据库开始回包才让驱动收到读取错误。
type commitReplyLoss struct {
	armed, lost atomic.Bool
}

type mysqlLossConn struct {
	net.Conn
	fault *commitReplyLoss
}

func (c *mysqlLossConn) Read(buf []byte) (int, error) {
	n, err := c.Conn.Read(buf)
	if n > 0 && c.fault.armed.Swap(false) {
		c.fault.lost.Store(true)
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

type mysqlLossConnector struct {
	driver.Connector
	fault *commitReplyLoss
}

func (p mysqlLossConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := p.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return mysqlLossDriver{c, p.fault}, nil
}

type mysqlLossDriver struct {
	driver.Conn
	fault *commitReplyLoss
}

func (c mysqlLossDriver) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	db, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, driver.ErrSkip
	}
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return mysqlLossTransaction{tx, c.fault}, nil
}

type mysqlLossTransaction struct {
	driver.Tx
	fault *commitReplyLoss
}

func (tx mysqlLossTransaction) Commit() error {
	tx.fault.armed.Store(true)
	return tx.Tx.Commit()
}

func discardCommitReply(t *testing.T, cfg *mysql.Config, m *biz.Material) {
	t.Helper()
	fault := new(commitReplyLoss)
	second := cfg.Clone()
	second.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := cfg.DialFunc(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &mysqlLossConn{raw, fault}, nil
	}
	c, err := mysql.NewConnector(second)
	require.NoError(t, err)
	conn := mysqlConnection(t, mysqlLossConnector{c, fault})
	result := databaseAttempt(m, biz.Send).mysqlTransaction(t.Context(), conn)
	require.True(t, fault.lost.Load())
	require.Equal(t, biz.Ambiguous, result.Kind)
}
