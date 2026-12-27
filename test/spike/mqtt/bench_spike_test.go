//go:build spike

package mqttspike

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

// 基准开关与时长：-race 会严重扭曲吞吐数据，因此基准只在 IOT_SPIKE_MQTT_BENCH=1 时运行（make spike-mqtt 单独以非 -race 运行）。
const (
	benchEnv        = "IOT_SPIKE_MQTT_BENCH"
	benchSecondsEnv = "IOT_SPIKE_MQTT_BENCH_SECONDS"
)

// benchCell 是基准矩阵的一格。
type benchCell struct {
	mode    CommitMode
	clients int
	payload int
	window  int // 每个客户端的在途 QoS1 上限（不等 PUBACK 连续发送的条数）
}

// benchResult 是一格的结果。
type benchResult struct {
	acked     int64
	rate      float64 // 条/秒
	p50, p99  time.Duration
	persisted uint64 // UPLINK 中的条数
	asyncErrs int64
}

// TestSpikeBenchmark 量化提交方式对吞吐与延迟的影响（JetStream 单副本或三副本、文件存储，本机回环网络）。
// 客户端为原始 MQTT 3.1.1 客户端：按窗口连续发送 QoS1 PUBLISH，延迟为 PUBLISH 写出到收到 PUBACK。
func TestSpikeBenchmark(t *testing.T) {
	if os.Getenv(benchEnv) != "1" {
		t.Skipf("设置 %s=1 运行基准（make spike-mqtt 会以非 -race 方式单独运行）", benchEnv)
	}
	dur := 2 * time.Second
	if s := os.Getenv(benchSecondsEnv); s != "" {
		v, err := strconv.ParseFloat(s, 64)
		require.NoError(t, err)
		dur = time.Duration(v * float64(time.Second))
	}
	modes := []CommitMode{CommitNone, CommitNoWait, CommitSync, CommitPipelined}
	cells := make([]benchCell, 0, len(modes)*11)
	for _, clients := range []int{1, 10, 100} {
		for _, size := range []int{128, 1024, 8192} {
			for _, m := range modes {
				cells = append(cells, benchCell{mode: m, clients: clients, payload: size, window: 32})
			}
		}
	}
	for _, clients := range []int{1, 100} {
		for _, m := range modes {
			cells = append(cells, benchCell{mode: m, clients: clients, payload: 256, window: 1})
		}
	}
	e := newSpikeEnv(t)
	switch os.Getenv("IOT_SPIKE_MQTT_REPLICAS") {
	case "", "1":
		e.replicas = 1
	case "3":
		// 使用独立三节点集群，绝不在压测环境或日常环境删除流。
		cluster := natscluster.Start(t)
		e.natsURL, e.js, e.replicas = cluster.URLs()[0], cluster.JS, 3
		e.clientOption = mq.WithNATSOptions(nats.UserInfo("iotctl", cluster.Password("iotctl")), nats.IgnoreDiscoveredServers())
	default:
		t.Fatal("IOT_SPIKE_MQTT_REPLICAS 仅支持 1 或 3")
	}
	lines := []string{
		fmt.Sprintf("JetStream 副本数 %d。", e.replicas),
		fmt.Sprintf("每格运行 %s。窗口为每个客户端不等 PUBACK 连续发送的条数；延迟为 PUBLISH 写出到收到 PUBACK。", dur),
		"",
		"| 客户端 | payload（B） | 窗口 | 提交方式 | 吞吐（条/秒） | p50（ms） | p99（ms） | 已确认 | 写入 UPLINK | 异步发布失败 |",
		"|---|---|---|---|---|---|---|---|---|---|",
	}
	for _, c := range cells {
		name := fmt.Sprintf("c%d-p%d-w%d-%s", c.clients, c.payload, c.window, c.mode)
		t.Run(name, func(t *testing.T) {
			r := runBenchCell(t, e, c, dur)
			lines = append(lines, fmt.Sprintf("| %d | %d | %d | %s | %.0f | %s | %s | %d | %d | %d |",
				c.clients, c.payload, c.window, c.mode, r.rate, ms(r.p50), ms(r.p99), r.acked, r.persisted, r.asyncErrs))
		})
	}
	spikeReport.section(t, "提交方式基准（吞吐与延迟）", lines)
}

// runBenchCell 启动独立节点、重建 UPLINK，运行一格基准。
func runBenchCell(t *testing.T, e *env, c benchCell, dur time.Duration) benchResult {
	t.Helper()
	e.resetStreams(t)
	n := e.startNode(t, Config{Node: "bench", Commit: c.mode, MaxPending: max(c.window, 1)}, "", nil)
	body := payload("bench", c.payload)
	clients := make([]*rawClient, c.clients)
	for i := range clients {
		rc, err := dialRaw(n.Addr(), fmt.Sprintf("pk.bench-%d", i))
		require.NoError(t, err)
		t.Cleanup(rc.close)
		clients[i] = rc
	}
	start := time.Now()
	until := start.Add(dur)
	results := make([][]time.Duration, len(clients))
	var g errgroup.Group
	for i, rc := range clients {
		g.Go(func() error {
			lat, err := rc.run(postTopic(rc.clientID), body, c.window, until)
			results[i] = lat
			return err
		})
	}
	require.NoError(t, g.Wait())
	elapsed := time.Since(start)
	var all []time.Duration
	for _, r := range results {
		all = append(all, r...)
	}
	res := benchResult{
		acked: int64(len(all)), rate: float64(len(all)) / elapsed.Seconds(),
		asyncErrs: n.Stats().AsyncErrors,
	}
	res.p50, res.p99, _ = summarize(all)
	if c.mode == CommitNoWait {
		// 异步发布在 PUBACK 之后才完成，等待写入稳定后再计数。
		pollUntil(func() bool { return e.uplinkCount(t) >= uint64(res.acked)-uint64(res.asyncErrs) }, 30*time.Second)
	}
	res.persisted = e.uplinkCount(t)
	if e.replicas == 3 && (c.mode == CommitPipelined || c.mode == CommitSync) {
		require.Positive(t, res.acked)
		require.Equal(t, uint64(res.acked), res.persisted, "肯定确认和三副本写入数量不符")
	}
	return res
}

// rawClient 是基准用的最小 MQTT 3.1.1 客户端：只实现 CONNECT、QoS1 PUBLISH 与 PUBACK。
type rawClient struct {
	clientID string
	conn     net.Conn
	br       *bufio.Reader
	sent     []atomic.Int64 // 按报文标识符记录发送时刻（UnixNano）
	once     sync.Once
}

// dialRaw 连接并完成 CONNECT / CONNACK（cleanSession=1，Username 与 ClientId 相同）。
func dialRaw(addr, clientID string) (*rawClient, error) {
	var d net.Dialer
	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		return nil, err
	}
	rc := &rawClient{
		clientID: clientID, conn: conn, br: bufio.NewReaderSize(conn, 64<<10),
		sent: make([]atomic.Int64, 1<<16),
	}
	var vh []byte
	vh = appendString(vh, "MQTT")
	vh = append(vh, 4, 0x82, 0, 60) // 协议级别 4；Username + Clean Session；Keep Alive 60 秒
	vh = appendString(vh, clientID)
	vh = appendString(vh, clientID)
	if _, err := conn.Write(appendPacket(nil, 0x10, vh)); err != nil {
		rc.close()
		return nil, err
	}
	typ, body, err := rc.read()
	if err != nil || typ != 0x20 || len(body) != 2 || body[1] != 0 {
		rc.close()
		return nil, fmt.Errorf("CONNACK 异常: type=%#x body=%v err=%w", typ, body, err)
	}
	return rc, nil
}

// run 以 window 为在途上限连续发布，直到 until；之后等待全部在途确认，返回每条的延迟。
func (rc *rawClient) run(topic string, body []byte, window int, until time.Time) ([]time.Duration, error) {
	sem := make(chan struct{}, window)
	lat := make([]time.Duration, 0, 4096)
	readErr := make(chan error, 1)
	go func() {
		for {
			typ, b, err := rc.read()
			if err != nil {
				readErr <- err
				return
			}
			if typ != 0x40 || len(b) < 2 {
				continue
			}
			id := binary.BigEndian.Uint16(b)
			lat = append(lat, time.Duration(time.Now().UnixNano()-rc.sent[id].Load()))
			<-sem
		}
	}()
	var id uint16
	for time.Now().Before(until) {
		sem <- struct{}{}
		id = id%65535 + 1
		rc.sent[id].Store(time.Now().UnixNano())
		if _, err := rc.conn.Write(publishPacket(topic, id, body)); err != nil {
			return nil, err
		}
	}
	for range window {
		select {
		case sem <- struct{}{}:
		case err := <-readErr:
			return nil, fmt.Errorf("%s 等待 PUBACK: %w", rc.clientID, err)
		case <-time.After(30 * time.Second):
			return nil, fmt.Errorf("%s 等待 PUBACK 超时", rc.clientID)
		}
	}
	_, _ = rc.conn.Write([]byte{0xE0, 0}) // DISCONNECT
	rc.close()
	if err := <-readErr; err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		return nil, err
	}
	return lat, nil
}

func (rc *rawClient) close() { rc.once.Do(func() { _ = rc.conn.Close() }) }

// read 读取一个报文，返回类型（高 4 位）与剩余部分。
func (rc *rawClient) read() (byte, []byte, error) {
	h, err := rc.br.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	n, err := binary.ReadUvarint(rc.br) // MQTT 剩余长度与 uvarint 编码相同（最多 4 字节）
	if err != nil {
		return 0, nil, err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(rc.br, b); err != nil {
		return 0, nil, err
	}
	return h & 0xF0, b, nil
}

func publishPacket(topic string, id uint16, body []byte) []byte {
	vh := appendString(make([]byte, 0, len(topic)+len(body)+4), topic)
	vh = binary.BigEndian.AppendUint16(vh, id)
	vh = append(vh, body...)
	return appendPacket(make([]byte, 0, len(vh)+5), 0x32, vh) // PUBLISH，QoS1
}

func appendString(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func appendPacket(b []byte, header byte, rest []byte) []byte {
	b = append(b, header)
	b = binary.AppendUvarint(b, uint64(len(rest)))
	return append(b, rest...)
}
