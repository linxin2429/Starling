//go:build spike

// Package tdengine 是技术验证④（ADR-0019）：TDengine STMT2（ws/unified）批写吞吐、自动建子表、负载下加列、
// 复合主键、无复合主键表的部分列写入语义、CACHEMODEL 下 LAST 查询延迟、KEEP 与多端点故障切换。
//
// 运行：make spike-tdengine（testcontainers 启动 tdengine/tsdb:3.4.3.9，随机端口，独立网络）。
// 结果以「RESULT」前缀的日志行输出；设置 IOT_SPIKE_REPORT=<文件> 时同时追加到该文件。
package tdengine

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	tlog "github.com/taosdata/driver-go/v3/log"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/tdx"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// env 是全部验证共用的环境：一个 taosd（td1，自带 taosAdapter）+ 一个只运行 taosAdapter 的容器（adapter2）。
type env struct {
	nw       *testcontainers.DockerNetwork
	td1      *testutil.TDengine
	adapter2 *testutil.TDengine
}

var (
	shared  *env
	dbSeq   atomic.Int64
	reportM sync.Mutex
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	if os.Getenv("IOT_SPIKE_DRIVER_LOG") == "1" {
		// 排查用：输出驱动的重连与故障切换日志
		tlog.SetLevel(tlog.LogLevelInfo)
	}
	e, err := startEnv(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "启动验证环境失败:", err)
		os.Exit(1)
	}
	shared = e
	code := m.Run()
	e.terminate(context.Background())
	os.Exit(code)
}

func startEnv(ctx context.Context) (*env, error) {
	nw, err := network.New(ctx)
	if err != nil {
		return nil, err
	}
	e := &env{nw: nw}
	e.td1, err = testutil.StartTDengine(ctx, testutil.WithTDengineNetwork(nw, "td1"))
	if err != nil {
		e.terminate(ctx)
		return nil, err
	}
	e.adapter2, err = testutil.StartTDengine(ctx, testutil.WithTDengineNetwork(nw, "adapter2"),
		testutil.WithAdapterOnly("td1:6030"))
	if err != nil {
		e.terminate(ctx)
		return nil, err
	}
	return e, nil
}

func (e *env) terminate(ctx context.Context) {
	for _, td := range []*testutil.TDengine{e.adapter2, e.td1} {
		if td != nil {
			_ = td.Terminate(ctx)
		}
	}
	if e.nw != nil {
		_ = e.nw.Remove(ctx)
	}
}

// newClient 创建 tdx 客户端；endpoints 为空时只连接 td1。
func newClient(t testing.TB, conns int, endpoints ...string) *tdx.Client {
	t.Helper()
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = endpoints
	if len(endpoints) == 0 {
		cfg.Endpoints = []string{shared.td1.Endpoint}
	}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	cfg.WriteConnsPerDB = conns
	cfg.MaxOpenConns = max(conns, 4)
	cfg.RetryBackoff = 50 * time.Millisecond
	cfg.ReconnectInterval = 200 * time.Millisecond
	c, err := tdx.Open(context.Background(), cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// newDB 创建独立的验证库，测试结束时删除。
func newDB(t testing.TB, c *tdx.Client, opts tdx.DatabaseOptions) string {
	t.Helper()
	if opts.Name == "" {
		opts.Name = fmt.Sprintf("spike_%d", dbSeq.Add(1))
	}
	if opts.KeepDays == 0 {
		opts.KeepDays, opts.DurationDays = 3650, 10
	}
	opts.Replica = max(opts.Replica, 1)
	_, err := c.EnsureDatabase(context.Background(), opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		// 集群验证中节点已被停止时删除可能失败（VGroup offline），容器随后整体销毁，因此只记录不报错
		if _, err := c.DB().ExecContext(context.Background(), "DROP DATABASE IF EXISTS `"+opts.Name+"`"); err != nil {
			t.Logf("删除验证库 %s 失败: %v", opts.Name, err)
		}
	})
	return opts.Name
}

func exec(t testing.TB, c *tdx.Client, sqlText string) {
	t.Helper()
	_, err := c.DB().ExecContext(context.Background(), sqlText)
	require.NoError(t, err, sqlText)
}

// 平台标准的设备类标签（TD-21）与租户、产品 ID。
var (
	tagNames  = []string{"tenant_id", "product_id", "device_id"}
	tenantID  = idgen.Compact(uuid.MustParse("0190f3c2-5b7e-7cc2-a1f4-d5e6f7a8b9c0"))
	productID = idgen.Compact(uuid.MustParse("0190f3c3-5a1b-7e2f-9c4d-8e6a1b2c3d4e"))
)

func deviceTags() []tdx.Column {
	return []tdx.Column{
		{Name: "tenant_id", Type: tdx.Varchar(32)},
		{Name: "product_id", Type: tdx.Varchar(32)},
		{Name: "device_id", Type: tdx.Varchar(32)},
	}
}

// propStable 是典型的属性超级表：10 个属性列（数值、布尔、短文本）。
func propStable(db string) tdx.SuperTable {
	return tdx.SuperTable{DB: db, Name: "prop_bench", Tags: deviceTags(), Columns: []tdx.Column{
		{Name: "ts", Type: tdx.TypeTimestamp},
		{Name: "c_temperature", Type: tdx.TypeDouble},
		{Name: "c_humidity", Type: tdx.TypeFloat},
		{Name: "c_voltage", Type: tdx.TypeDouble},
		{Name: "c_current", Type: tdx.TypeDouble},
		{Name: "c_power", Type: tdx.TypeDouble},
		{Name: "c_mode", Type: tdx.TypeInt},
		{Name: "c_counter", Type: tdx.TypeBigInt},
		{Name: "c_switch", Type: tdx.TypeBool},
		{Name: "c_alarm", Type: tdx.TypeBool},
		{Name: "c_label", Type: tdx.Varchar(32)},
	}}
}

var propColumns = []string{
	"ts", "c_temperature", "c_humidity", "c_voltage", "c_current", "c_power",
	"c_mode", "c_counter", "c_switch", "c_alarm", "c_label",
}

func propRow(ts time.Time, i int) []any {
	f := float64(i % 1000)
	return []any{ts, 20 + f/100, float32(50 + f/50), 220 + f/1000, 1 + f/1000, 220 * (1 + f/1000), i % 4, int64(i), i%2 == 0, false, "normal"}
}

type device struct {
	id    string
	table string
	tags  []string
}

func makeDevices(t testing.TB, prefix string, n int) []device {
	t.Helper()
	out := make([]device, n)
	for i := range out {
		id := idgen.New()
		name, err := tdx.SubTableName(prefix, id)
		require.NoError(t, err)
		out[i] = device{id: idgen.Compact(id), table: name, tags: []string{tenantID, productID, idgen.Compact(id)}}
	}
	return out
}

// latencies 收集耗时样本并计算分位数。
type latencies struct {
	mu sync.Mutex
	d  []time.Duration
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.d = append(l.d, d)
	l.mu.Unlock()
}

func (l *latencies) pct(p float64) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.d) == 0 {
		return 0
	}
	s := slices.Clone(l.d)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	idx := int(float64(len(s)-1) * p)
	return s[idx]
}

func (l *latencies) maxD() time.Duration { return l.pct(1) }

// report 输出一行验证结果，并在设置 IOT_SPIKE_REPORT 时追加到报告文件。
func report(t testing.TB, item, format string, args ...any) {
	t.Helper()
	line := fmt.Sprintf("RESULT [%s] %s", item, fmt.Sprintf(format, args...))
	t.Log(line)
	path := os.Getenv("IOT_SPIKE_REPORT")
	if path == "" {
		return
	}
	reportM.Lock()
	defer reportM.Unlock()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Logf("写报告失败: %v", err)
		return
	}
	defer f.Close()
	_, _ = f.WriteString(strings.TrimSpace(line) + "\n")
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d.Microseconds())/1000) }
