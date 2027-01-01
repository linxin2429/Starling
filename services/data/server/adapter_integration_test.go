//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
	"github.com/taosdata/driver-go/v3/ws/unified"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// 两条连接使用同一套临时数据库，凭据和端点均不同。只访问本用例新建的容器，
// 不从环境变量、compose 或用户配置读取数据库地址与口令。
type adapterPair struct {
	writer             *tdx.Client
	reader             *tdx.Reader
	ws                 *unified.Client
	endpoint, password string
}

const adapterDatabase = "iot_d30"

func newAdapterPair(t *testing.T) *adapterPair {
	t.Helper()
	ctx := t.Context()
	nw, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, nw.Remove(context.Background())) })
	node, err := testutil.StartTDengine(ctx, testutil.WithTDengineNetwork(nw, "tdengine"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, node.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	admin, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close()) }()
	_, err = admin.EnsureDatabase(ctx, tdx.DatabaseOptions{
		Name: adapterDatabase, KeepDays: 30, DurationDays: 10, Replica: 1, CacheModel: tdx.CacheModelBoth,
	})
	require.NoError(t, err)
	create := func(user string) string {
		password := rand.Text() + "aA1!"
		created, err := admin.CreateBusinessAccount(ctx, user, password)
		require.NoError(t, err)
		require.True(t, created)
		ok, err := admin.HasBusinessAccount(ctx, user)
		require.NoError(t, err)
		require.True(t, ok, "专用业务账号须为普通账号且 SYSINFO=0")
		return password
	}
	cfg.User, cfg.Password = tdx.WriterAccount, create(tdx.WriterAccount)
	writer, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, writer.Close()) })
	endpoint := startReaderAdapter(t, nw)
	cfg.Endpoints = []string{endpoint}
	cfg.User, cfg.Password = tdx.ReaderAccount, create(tdx.ReaderAccount)
	reader, err := tdx.OpenReader(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close()) })
	require.NoError(t, reader.ServerStatus(ctx))
	opts := unified.NewConfig([]string{"ws://" + endpoint + "/ws"})
	opts.User, opts.Passwd, opts.DbName = cfg.User, cfg.Password, adapterDatabase
	opts.ReadTimeout, opts.WriteTimeout = 8*time.Second, 5*time.Second
	opts.InterpolateParams = false
	ws, err := unified.NewClient(opts, "/ws")
	require.NoError(t, err)
	t.Cleanup(ws.Close)
	require.NoError(t, ws.Connect())
	return &adapterPair{writer: writer, reader: reader, ws: ws, endpoint: endpoint, password: cfg.Password}
}

// startReaderAdapter 与部署使用同一条启动命令和同一组配置文件。
func startReaderAdapter(t *testing.T, nw *testcontainers.DockerNetwork) string {
	t.Helper()
	ctx := t.Context()
	ctr, err := testcontainers.Run(ctx, testutil.TDengineImage,
		network.WithNetwork([]string{"td-reader"}, nw),
		testcontainers.WithExposedPorts(testutil.TaosAdapterPort),
		testcontainers.WithEntrypoint("/usr/bin/taosadapter"),
		testcontainers.WithCmd("-c", "/etc/taos/taosadapter.toml"),
		testcontainers.WithEnv(map[string]string{"TZ": "UTC", "TAOS_FIRST_EP": "tdengine:6030"}),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				HostFilePath:      "../../../deploy/tdengine/taosadapter-reader.toml",
				ContainerFilePath: "/etc/taos/taosadapter.toml", FileMode: 0o444,
			},
			testcontainers.ContainerFile{
				HostFilePath:      "../../../deploy/tdengine/reader-taos.cfg",
				ContainerFilePath: "/etc/taos/taos.cfg", FileMode: 0o444,
			},
		),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/metrics").WithPort(testutil.TaosAdapterPort)))
	if ctr != nil {
		t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(ctr)) })
	}
	require.NoError(t, err)
	endpoint, err := ctr.PortEndpoint(ctx, testutil.TaosAdapterPort, "")
	require.NoError(t, err)
	return endpoint
}

// post 仅发送到测试实例，不跟随重定向，错误诊断不展示认证头。
func (e *adapterPair) post(t *testing.T, path, body string, compressed bool) ([]byte, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+e.endpoint+path, strings.NewReader(body))
	require.NoError(t, err)
	req.SetBasicAuth(tdx.ReaderAccount, e.password)
	if !compressed {
		req.Header.Set("Accept-Encoding", "identity")
	}
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	require.NoError(t, err)
	return raw, resp.StatusCode
}

func (e *adapterPair) restSQL(t *testing.T, query string) error {
	t.Helper()
	body, status := e.post(t, "/rest/sql", query, false)
	var reply struct {
		Code *int   `json:"code"`
		Desc string `json:"desc"`
	}
	require.NoError(t, json.Unmarshal(body, &reply))
	require.NotNil(t, reply.Code)
	if *reply.Code != 0 {
		require.Equal(t, http.StatusForbidden, status)
		require.Equal(t, 65535, *reply.Code)
		return fmt.Errorf("适配器返回 %d: %s", *reply.Code, reply.Desc)
	}
	require.Equal(t, http.StatusOK, status)
	return nil
}

// TestAdapterIsolation 锁定 ADR-0046 的允许与拒绝矩阵。任何方向的变化都需重新审视补偿措施。
func TestAdapterIsolation(t *testing.T) {
	t.Parallel()
	e := newAdapterPair(t)
	_, err := e.writer.DB().ExecContext(t.Context(), "CREATE TABLE iot_d30.probe (ts TIMESTAMP, reading INT)")
	require.NoError(t, err)
	t.Run("sql", e.checkSQL)
	t.Run("plugins", e.checkDisabledPlugins)
	t.Run("writes", e.checkWrites)
	t.Run("schemaless", func(t *testing.T) { e.checkDrift(t, nil) })
}

func (e *adapterPair) checkSQL(t *testing.T) {
	execWS := func(_ *testing.T, query string) error {
		_, err := e.ws.Exec(0, query)
		return err
	}
	for name, exec := range map[string]func(*testing.T, string) error{"REST": e.restSQL, "WebSocket": execWS} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, exec(t, "  SeLeCt COUNT(*) FROM iot_d30.probe"))
			for _, query := range []string{
				"CREATE TABLE iot_d30.denied (ts TIMESTAMP, reading INT)",
				"ALTER TABLE iot_d30.probe ADD COLUMN denied INT",
				"DELETE FROM iot_d30.probe WHERE ts > 0",
				"SHOW DATABASES",
				"DESCRIBE iot_d30.probe",
				"DROP TABLE iot_d30.probe",
			} {
				for _, prefix := range []string{"", "/* check */ "} {
					// 只有拒绝规则命中才算验证成功，连接失败、语法错误与表不存在均不能作为拒绝依据。
					err := exec(t, prefix+query)
					if assert.Error(t, err, prefix+query) {
						assert.Contains(t, strings.ToLower(err.Error()), "reject", prefix+query)
					}
				}
			}
			require.NoError(t, exec(t, "SELECT COUNT(*) FROM iot_d30.probe"))
		})
	}
}

func (e *adapterPair) checkDisabledPlugins(t *testing.T) {
	at := time.Now().Add(-time.Minute)
	for path, payload := range map[string]string{
		"/influxdb/v1/write?db=iot_d30":       fmt.Sprintf("influx_probe,site=east reading=1i %d", at.UnixNano()),
		"/opentsdb/v1/put/iot_d30":            fmt.Sprintf(`{"metric":"json_probe","timestamp":%d,"value":1,"tags":{"site":"east"}}`, at.Unix()),
		"/opentsdb/v1/telnet/iot_d30":         fmt.Sprintf("put telnet_probe %d 1 site=east", at.Unix()),
		"/prometheus/v1/remote_write/iot_d30": "",
	} {
		raw, status := e.post(t, path, payload, false)
		assert.Equal(t, http.StatusNotFound, status, "%s: %s", path, raw)
		// 3.4.3.9 在 Go 默认的 gzip 协商下会返回空的 200。须同时检查插件没有创建任何表。
		raw, status = e.post(t, path, payload, true)
		assert.Equal(t, http.StatusOK, status, "%s: %s", path, raw)
		assert.Empty(t, raw, path)
	}
	names, err := e.writer.SuperTables(t.Context(), adapterDatabase)
	require.NoError(t, err)
	assert.Empty(t, names, "已禁用的 HTTP 协议插件不应创建超级表")
}

func (e *adapterPair) checkWrites(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Minute)
	t.Run("REST", func(t *testing.T) {
		query := fmt.Sprintf("INSERT INTO iot_d30.probe VALUES (%d,1)", now.UnixMilli())
		require.NoError(t, e.restSQL(t, query))
	})
	t.Run("WebSocket", func(t *testing.T) {
		query := fmt.Sprintf("INSERT INTO iot_d30.probe VALUES (%d,2)", now.Add(time.Second).UnixMilli())
		n, err := e.ws.Exec(0, query)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})
	t.Run("STMT", func(t *testing.T) { e.writeStmt(t, now.Add(2*time.Second)) })
	t.Run("STMT2", func(t *testing.T) {
		stmt, err := e.ws.InitStmt(0)
		require.NoError(t, err)
		defer func() { assert.NoError(t, stmt.Close(0)) }()
		require.NoError(t, stmt.Prepare(0, "INSERT INTO iot_d30.probe VALUES (?,?)"))
		require.NoError(t, stmt.Bind([]*commonstmt.TaosStmt2BindData{{
			Cols: [][]driver.Value{{now.Add(3 * time.Second)}, {int32(4)}},
		}}))
		n, err := stmt.Exec(0)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})
	// 用写入端独立读取，防止请求被忽略却报告成功。
	query := fmt.Sprintf("SELECT reading FROM iot_d30.probe WHERE ts >= %d ORDER BY ts LIMIT 5", now.UnixMilli())
	rows, err := e.writer.DB().QueryContext(t.Context(), query)
	require.NoError(t, err)
	defer rows.Close()
	var values []int
	for rows.Next() {
		var value int
		require.NoError(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []int{1, 2, 3, 4}, values)
}

// driver-go 3.8.2 的旧 STMT API 已转发至 STMT2。此处直接与旧协议端点交互，分别验证两条链路。
func (e *adapterPair) writeStmt(t *testing.T, at time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, "ws://"+e.endpoint+"/rest/stmt", nil)
	if resp != nil {
		defer resp.Body.Close()
	}
	require.NoError(t, err)
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	require.NoError(t, conn.SetReadDeadline(deadline))
	require.NoError(t, conn.SetWriteDeadline(deadline))
	type result struct {
		Action   string `json:"action"`
		Code     *int   `json:"code"`
		Message  string `json:"message"`
		StmtID   uint64 `json:"stmt_id"`
		Affected int    `json:"affected"`
	}
	var reqID int
	send := func(action string, args map[string]any) result {
		t.Helper()
		reqID++
		args["req_id"] = reqID
		require.NoError(t, conn.WriteJSON(map[string]any{"action": action, "args": args}))
		var reply result
		require.NoError(t, conn.ReadJSON(&reply))
		require.Equal(t, action, reply.Action)
		require.NotNil(t, reply.Code)
		require.Zero(t, *reply.Code, "%s: %s", action, reply.Message)
		return reply
	}
	send("conn", map[string]any{"user": tdx.ReaderAccount, "password": e.password, "db": adapterDatabase})
	id := send("init", map[string]any{}).StmtID
	send("prepare", map[string]any{"stmt_id": id, "sql": "INSERT INTO iot_d30.probe VALUES (?,?)"})
	send("bind", map[string]any{"stmt_id": id, "columns": [][]int64{{at.UnixMilli()}, {3}}})
	send("add_batch", map[string]any{"stmt_id": id})
	assert.Equal(t, 1, send("exec", map[string]any{"stmt_id": id}).Affected)
}
