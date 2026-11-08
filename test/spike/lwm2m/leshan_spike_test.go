//go:build spike

package lwm2m_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/test/spike/lwm2m"
)

// 互通对端：Leshan demo client（Maven Central）与运行它的 JRE 镜像，均固定版本。
const (
	leshanVersion  = "2.0.0-M18"
	leshanSHA256   = "7519d31d94ef053aa9ccd269a12169b4d46f17cd7ffcdf1af437137114a59443"
	temurinImage   = "eclipse-temurin:21.0.13_9-jre-alpine-3.22"
	composeProject = "iot-spike-lwm2m"
	jarEnv         = "IOT_SPIKE_LWM2M_JAR"
	jarInContainer = "/opt/leshan/leshan-demo-client.jar"
)

// 等待时间上限。Leshan 在 JVM 启动后才注册，冷启动需要数秒。
const (
	waitRegister = 60 * time.Second
	waitEvent    = 30 * time.Second
	tick         = 100 * time.Millisecond
	reqTimeout   = 10 * time.Second
)

// 互通用例的过期参数：宽限期与扫描间隔，lifetime 过期用例据此计算上界。
const (
	expiryGrace   = time.Second
	sweepInterval = 200 * time.Millisecond
)

// recorder 收集注册生命周期事件，供 Eventually 断言。
type recorder struct {
	mu     sync.Mutex
	events []lwm2m.Event
}

func (r *recorder) add(e lwm2m.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

// matching 返回指定 endpoint、指定类型的事件。
func (r *recorder) matching(endpoint string, t lwm2m.EventType) []lwm2m.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []lwm2m.Event
	for i := range r.events {
		if e := &r.events[i]; e.Type == t && e.Registration.Endpoint == endpoint {
			out = append(out, *e)
		}
	}
	return out
}

// spikeEnv 是一次互通用例的服务端与事件记录。
type spikeEnv struct {
	srv *lwm2m.Server
	rec *recorder
	psk *lwm2m.MemoryPSKStore
}

// startServer 启动服务端原型；mutate 可调整缺省配置（缺省 UDP 与 DTLS 都监听 0.0.0.0 的随机端口）。
func startServer(t *testing.T, mutate ...func(*lwm2m.Config)) *spikeEnv {
	t.Helper()
	env := &spikeEnv{rec: &recorder{}, psk: lwm2m.NewMemoryPSKStore()}
	cfg := lwm2m.Config{
		UDPAddr:              "0.0.0.0:0",
		DTLSAddr:             "0.0.0.0:0",
		PSK:                  env.psk,
		DTLSConnectionID:     true,
		DTLSHandshakeTimeout: 5 * time.Second,
		ExpiryGrace:          expiryGrace,
		SweepInterval:        sweepInterval,
		OnEvent:              env.rec.add,
	}
	for _, m := range mutate {
		m(&cfg)
	}
	logger := slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelInfo}))
	srv, err := lwm2m.Listen(cfg, clock.Real(), logger)
	require.NoError(t, err)
	env.srv = srv
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return env
}

func port(a net.Addr) int {
	ua, ok := a.(*net.UDPAddr)
	if !ok {
		panic(fmt.Sprintf("不是 UDP 地址：%v", a))
	}
	return ua.Port
}

// leshanJar 返回已下载的 Leshan jar 路径，并再次校验 sha256（make spike-lwm2m 下载时已校验一次）。
func leshanJar(t *testing.T) string {
	t.Helper()
	p := os.Getenv(jarEnv)
	if p == "" {
		t.Fatalf("未设置 %s：请用 make spike-lwm2m 运行（会下载并校验 leshan-demo-client %s）", jarEnv, leshanVersion)
	}
	f, err := os.Open(p)
	require.NoError(t, err)
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, f)
	require.NoError(t, err)
	require.Equal(t, leshanSHA256, hex.EncodeToString(h.Sum(nil)), "Leshan jar 的 sha256 不匹配")
	return p
}

// logWriter 把容器日志转发到测试输出，便于定位互通问题。
type logWriter struct {
	t      *testing.T
	prefix string
}

func (w logWriter) Accept(l testcontainers.Log) {
	w.t.Logf("[%s] %s", w.prefix, strings.TrimRight(string(l.Content), "\n"))
}

// leshan 是一个运行中的 Leshan demo client 容器。
type leshan struct {
	ctr      *testcontainers.DockerContainer
	endpoint string
}

// startLeshan 启动 Leshan demo client，args 追加在 -u / -n 之后。容器名与标签带 project 名，用例结束时删除。
func startLeshan(t *testing.T, endpoint, serverURL string, args ...string) *leshan {
	t.Helper()
	jar := leshanJar(t)
	cmd := append([]string{"java", "-jar", jarInContainer, "-u", serverURL, "-n", endpoint}, args...)
	ctr, err := testcontainers.Run(context.Background(), temurinImage,
		testcontainers.WithName(composeProject+"-"+endpoint),
		testcontainers.WithLabels(map[string]string{
			"com.docker.compose.project": composeProject,
			"iot.spike":                  "lwm2m",
		}),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath: jar, ContainerFilePath: jarInContainer, FileMode: 0o444,
		}),
		testcontainers.WithCmd(cmd...),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.ExtraHosts = append(hc.ExtraHosts, "host.docker.internal:host-gateway")
		}),
		testcontainers.WithLogConsumerConfig(&testcontainers.LogConsumerConfig{
			Consumers: []testcontainers.LogConsumer{logWriter{t: t, prefix: endpoint}},
		}),
	)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	return &leshan{ctr: ctr, endpoint: endpoint}
}

// signal 向容器主进程发送信号：SIGTERM 触发 Leshan 关闭钩子（发送 Deregister），SIGKILL 模拟设备掉电。
func (l *leshan) signal(t *testing.T, sig string) {
	t.Helper()
	_, err := dockerClient(t).ContainerKill(context.Background(), l.ctr.GetContainerID(), client.ContainerKillOptions{Signal: sig})
	require.NoError(t, err)
}

func waitRegistered(t *testing.T, env *spikeEnv, endpoint string) lwm2m.Registration {
	t.Helper()
	var reg lwm2m.Registration
	require.Eventually(t, func() bool {
		var ok bool
		reg, ok = env.srv.Registry().ByEndpoint(endpoint)
		return ok
	}, waitRegister, tick, "Leshan 未在 %s 内完成注册", waitRegister)
	return reg
}

func reqCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reqTimeout)
	t.Cleanup(cancel)
	return ctx
}

func hostURL(scheme string, a net.Addr) string {
	return scheme + "://host.docker.internal:" + strconv.Itoa(port(a))
}

// TestLeshanInterop 用非安全 CoAP 验证注册、读、写、执行、发现、观察、更新与注销全流程。
func TestLeshanInterop(t *testing.T) {
	t.Parallel()
	env := startServer(t)
	const ep = "spike-leshan-plain"
	// 通信周期 5 秒：Leshan 每 5 秒发送一次不带参数的 Update，用于验证客户端自发更新。
	device := startLeshan(t, ep, hostURL("coap", env.srv.UDPAddr()), "-l", "300", "-cp", "5")

	reg := waitRegistered(t, env, ep)
	t.Run("register", func(t *testing.T) {
		t.Logf("注册信息：version=%s binding=%s lifetime=%s queue=%v objects=%v versions=%v",
			reg.Version, reg.Binding, reg.Lifetime, reg.QueueMode, reg.Objects, reg.ObjectVersions)
		assert.Equal(t, "1.1", reg.Version)
		assert.Contains(t, reg.Binding, "U")
		assert.Equal(t, 300*time.Second, reg.Lifetime)
		assert.False(t, reg.Secure())
		for _, p := range []lwm2m.Path{lwm2m.MustPath(1, 0), lwm2m.MustPath(3, 0), lwm2m.MustPath(3303, 0)} {
			assert.True(t, reg.HasObject(p), "注册负载缺少 %s", p)
		}
	})

	t.Run("read-single-resource", func(t *testing.T) { testReadSingle(t, env, ep) })
	t.Run("read-object-instance", func(t *testing.T) { testReadInstance(t, env, ep) })
	t.Run("data-types", func(t *testing.T) { testDataTypes(t, env, ep) })
	t.Run("discover", func(t *testing.T) {
		links, err := env.srv.Discover(reqCtx(t), ep, lwm2m.MustPath(3, 0))
		require.NoError(t, err)
		targets := make([]string, 0, len(links))
		for _, l := range links {
			targets = append(targets, l.Target)
		}
		assert.Contains(t, targets, "/3/0/0")
		assert.Contains(t, targets, "/3/0/13")
	})
	t.Run("write", func(t *testing.T) { testWrite(t, env, ep) })
	t.Run("execute", func(t *testing.T) { testExecute(t, env, ep) })
	t.Run("observe", func(t *testing.T) { testObserve(t, env, ep) })
	t.Run("update", func(t *testing.T) { testUpdate(t, env, ep) })
	t.Run("deregister", func(t *testing.T) {
		device.signal(t, "SIGTERM")
		require.Eventually(t, func() bool {
			return len(env.rec.matching(ep, lwm2m.EventDeregistered)) == 1
		}, waitEvent, tick, "Leshan 退出时未发送 Deregister")
		_, ok := env.srv.Registry().ByEndpoint(ep)
		assert.False(t, ok)
		_, err := env.srv.Read(reqCtx(t), ep, lwm2m.MustPath(3, 0, 0), lwm2m.FormatText)
		assert.True(t, errorx.IsReason(err, lwm2m.ReasonRegistrationNotFound), "注销后下行应返回未注册：%v", err)
	})
}

// testReadSingle 读取单个资源（/3/0/0 制造商），覆盖各内容格式；同时探测原型未实现解码的格式是否被 Leshan 支持。
func testReadSingle(t *testing.T, env *spikeEnv, ep string) {
	manufacturer := lwm2m.MustPath(3, 0, 0)
	for _, f := range []lwm2m.ContentFormat{
		lwm2m.FormatText, lwm2m.FormatTLV, lwm2m.FormatSenMLJSON, lwm2m.FormatSenMLCBOR,
	} {
		t.Run(f.String(), func(t *testing.T) {
			c, err := env.srv.Read(reqCtx(t), ep, manufacturer, f)
			require.NoError(t, err)
			assert.Equal(t, f, c.Format)
			v, ok := c.Value(manufacturer)
			require.True(t, ok, "响应缺少 %s：%v", manufacturer, c.Records)
			assert.Equal(t, "Leshan Demo Device", v.AsString())
		})
	}
	// 原型未实现解码的格式：断言 Leshan 的实际行为（结论写入 ADR-0021「内容格式探测」）。
	// supported 为 true 表示 Leshan 以请求的格式返回 2.05（原型只拿到原始负载，解码报不支持的格式）；
	// 否则断言设备返回的错误码。
	for _, tt := range []struct {
		format    lwm2m.ContentFormat
		supported bool
		wantCode  errorx.Code
	}{
		{format: lwm2m.FormatCBOR, supported: true},
		{format: lwm2m.FormatLwM2MJSON, supported: true},
		// Leshan 2.0.0-M18 不支持 LwM2M CBOR（11544），返回 4.06。
		{format: lwm2m.FormatLwM2MCBOR, wantCode: errorx.CodeUnimplemented},
		// 对字符串资源请求 Opaque，Leshan 编码异常返回 5.00，而不是 4.06。
		{format: lwm2m.FormatOpaque, wantCode: errorx.CodeInternal},
	} {
		t.Run("probe-"+tt.format.String(), func(t *testing.T) {
			c, err := env.srv.Read(reqCtx(t), ep, manufacturer, tt.format)
			t.Logf("Read %s accept=%s → format=%s payload=%x err=%v", manufacturer, tt.format, c.Format, c.Payload, err)
			if !tt.supported {
				assert.True(t, errorx.IsReason(err, lwm2m.ReasonDeviceResponse), "应为设备错误响应：%v", err)
				assert.True(t, errorx.IsCode(err, tt.wantCode), "错误码不符：%v", err)
				return
			}
			assert.True(t, errorx.IsReason(err, lwm2m.ReasonUnsupportedFormat), "原型未实现该格式的解码：%v", err)
			assert.Equal(t, tt.format, c.Format, "Leshan 应以请求的内容格式返回")
			assert.Contains(t, string(c.Payload), "Leshan Demo Device", "负载应包含资源值")
		})
	}
	t.Run("multi-instance-resource", func(t *testing.T) {
		// /3442/0/1120 是 LwM2M 测试对象的多实例整数资源。
		res := lwm2m.MustPath(3442, 0, 1120)
		for _, f := range []lwm2m.ContentFormat{lwm2m.FormatTLV, lwm2m.FormatSenMLJSON, lwm2m.FormatSenMLCBOR} {
			c, err := env.srv.Read(reqCtx(t), ep, res, f)
			require.NoError(t, err)
			require.Len(t, c.Records, 1, f.String())
			assert.Equal(t, lwm2m.MustPath(3442, 0, 1120, 0), c.Records[0].Path, f.String())
			i, err := c.Records[0].Value.AsInt()
			require.NoError(t, err)
			assert.Equal(t, int64(1024), i, f.String())
		}
	})
	t.Run("unsupported-format", func(t *testing.T) {
		// Leshan 2.0.0-M18 不支持 LwM2M CBOR（11544），返回 4.06。
		_, err := env.srv.Read(reqCtx(t), ep, manufacturer, lwm2m.FormatLwM2MCBOR)
		assert.True(t, errorx.IsCode(err, errorx.CodeUnimplemented), "应返回 4.06：%v", err)
	})
	t.Run("not-found", func(t *testing.T) {
		_, err := env.srv.Read(reqCtx(t), ep, lwm2m.MustPath(3, 7), lwm2m.FormatTLV)
		assert.True(t, errorx.IsCode(err, errorx.CodeNotFound), "读取不存在的实例应返回 4.04：%v", err)
	})
}

// testReadInstance 读取对象实例 /3/0 与对象 /3，比较三种格式解出的公共资源。
func testReadInstance(t *testing.T, env *spikeEnv, ep string) {
	for _, f := range []lwm2m.ContentFormat{lwm2m.FormatTLV, lwm2m.FormatSenMLJSON, lwm2m.FormatSenMLCBOR} {
		for _, target := range []lwm2m.Path{lwm2m.MustPath(3, 0), lwm2m.MustPath(3)} {
			t.Run(f.String()+target.String(), func(t *testing.T) {
				c, err := env.srv.Read(reqCtx(t), ep, target, f)
				require.NoError(t, err)
				t.Logf("Read %s %s：%d 条记录，%d 字节", target, f, len(c.Records), len(c.Payload))
				v, ok := c.Value(lwm2m.MustPath(3, 0, 0))
				require.True(t, ok)
				assert.Equal(t, "Leshan Demo Device", v.AsString())
				battery, ok := c.Value(lwm2m.MustPath(3, 0, 9))
				require.True(t, ok)
				level, err := battery.AsInt()
				require.NoError(t, err)
				assert.True(t, level >= 0 && level <= 100, "电量越界：%d", level)
				for i := range c.Records {
					p := c.Records[i].Path
					assert.True(t, p.HasPrefix(target), "记录 %s 不在 %s 下", p, target)
				}
			})
		}
	}
}

// testObject 是 LwM2M 测试对象 3442 的实例，含全部基本数据类型的单实例与多实例资源。
var testObject = lwm2m.MustPath(3442, 0)

func res3442(id int) lwm2m.Path { return lwm2m.MustPath(3442, 0, id) }

// typedValues 是测试对象各类型资源的期望值。
type typedValues struct {
	str    string
	i      int64
	u      uint64
	f      float64
	b      bool
	opaque []byte
	tm     int64
	objlnk lwm2m.Objlnk
}

func (v typedValues) records() []lwm2m.Record {
	return []lwm2m.Record{
		{Path: res3442(110), Value: lwm2m.StringValue(v.str)},
		{Path: res3442(120), Value: lwm2m.IntValue(v.i)},
		{Path: res3442(125), Value: lwm2m.Value{Kind: lwm2m.KindUnsigned, Uint: v.u}},
		{Path: res3442(130), Value: lwm2m.FloatValue(v.f)},
		{Path: res3442(140), Value: lwm2m.BoolValue(v.b)},
		{Path: res3442(150), Value: lwm2m.OpaqueValue(v.opaque)},
		{Path: res3442(160), Value: lwm2m.TimeValue(time.Unix(v.tm, 0))},
		{Path: res3442(170), Value: lwm2m.ObjlnkValue(v.objlnk.ObjectID, v.objlnk.InstanceID)},
	}
}

// assertTyped 按资源的对象模型类型解释读取结果（TLV 不带类型，需要按模型解释）。
func assertTyped(t *testing.T, c lwm2m.Content, want typedValues) {
	t.Helper()
	get := func(id int) lwm2m.Value {
		v, ok := c.Value(res3442(id))
		require.True(t, ok, "缺少资源 %d", id)
		return v
	}
	assert.Equal(t, want.str, get(110).AsString())
	i, err := get(120).AsInt()
	require.NoError(t, err)
	assert.Equal(t, want.i, i)
	u, err := get(125).AsUint()
	require.NoError(t, err)
	assert.Equal(t, want.u, u)
	f, err := get(130).AsFloat()
	require.NoError(t, err)
	assert.InDelta(t, want.f, f, 1e-9)
	b, err := get(140).AsBool()
	require.NoError(t, err)
	assert.Equal(t, want.b, b)
	assert.Equal(t, want.opaque, get(150).AsBytes())
	tm, err := get(160).AsInt()
	require.NoError(t, err)
	assert.Equal(t, want.tm, tm)
	o, err := get(170).AsObjlnk()
	require.NoError(t, err)
	assert.Equal(t, want.objlnk, o)
}

// testDataTypes 用测试对象 3442 验证各数据类型在 TLV / SenML JSON / SenML CBOR 下的读与写（部分更新）往返。
func testDataTypes(t *testing.T, env *spikeEnv, ep string) {
	initial := typedValues{
		str: "initial value", i: 1024, u: 1 << 63, f: 3.14159, b: true,
		opaque: []byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}, tm: 946684800,
		objlnk: lwm2m.Objlnk{ObjectID: 3, InstanceID: 0},
	}
	formats := []lwm2m.ContentFormat{lwm2m.FormatTLV, lwm2m.FormatSenMLJSON, lwm2m.FormatSenMLCBOR}
	for _, f := range formats {
		t.Run("read-"+f.String(), func(t *testing.T) {
			c, err := env.srv.Read(reqCtx(t), ep, testObject, f)
			require.NoError(t, err)
			assertTyped(t, c, initial)
		})
	}
	for n, f := range formats {
		t.Run("write-"+f.String(), func(t *testing.T) {
			want := typedValues{
				str: "写入-" + f.String(), i: -42 - int64(n), u: 1<<63 + uint64(n), f: -2.5 * float64(n+1),
				b: n%2 == 0, opaque: []byte{0xde, 0xad, 0xbe, byte(n)}, tm: 1700000000 + int64(n),
				objlnk: lwm2m.Objlnk{ObjectID: 1, InstanceID: uint16(n)},
			}
			require.NoError(t, env.srv.Write(reqCtx(t), ep, testObject, f, want.records(), lwm2m.WritePartialUpdate))
			c, err := env.srv.Read(reqCtx(t), ep, testObject, f)
			require.NoError(t, err)
			assertTyped(t, c, want)
		})
	}
}

// testWrite 覆盖 Replace（PUT，text / TLV / SenML JSON）、Partial Update（POST，SenML CBOR）与只读资源写入失败。
func testWrite(t *testing.T, env *spikeEnv, ep string) {
	utcOffset, timezone := lwm2m.MustPath(3, 0, 14), lwm2m.MustPath(3, 0, 15)
	readBack := func(t *testing.T, p lwm2m.Path) string {
		c, err := env.srv.Read(reqCtx(t), ep, p, lwm2m.FormatText)
		require.NoError(t, err)
		v, _ := c.Value(p)
		return v.AsString()
	}
	cases := []struct {
		name   string
		format lwm2m.ContentFormat
		target lwm2m.Path
		mode   lwm2m.WriteMode
		values map[lwm2m.Path]string
	}{
		{"replace-text", lwm2m.FormatText, utcOffset, lwm2m.WriteReplace, map[lwm2m.Path]string{utcOffset: "+08:00"}},
		{"replace-tlv", lwm2m.FormatTLV, timezone, lwm2m.WriteReplace, map[lwm2m.Path]string{timezone: "Asia/Shanghai"}},
		{"replace-senml-json", lwm2m.FormatSenMLJSON, utcOffset, lwm2m.WriteReplace, map[lwm2m.Path]string{utcOffset: "-05:00"}},
		{
			"partial-update-senml-cbor", lwm2m.FormatSenMLCBOR, lwm2m.MustPath(3, 0), lwm2m.WritePartialUpdate,
			map[lwm2m.Path]string{utcOffset: "+01:00", timezone: "Europe/Paris"},
		},
		{
			"partial-update-tlv", lwm2m.FormatTLV, lwm2m.MustPath(3, 0), lwm2m.WritePartialUpdate,
			map[lwm2m.Path]string{utcOffset: "+09:00", timezone: "Asia/Tokyo"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recs := make([]lwm2m.Record, 0, len(tc.values))
			for p, v := range tc.values {
				recs = append(recs, lwm2m.Record{Path: p, Value: lwm2m.StringValue(v)})
			}
			require.NoError(t, env.srv.Write(reqCtx(t), ep, tc.target, tc.format, recs, tc.mode))
			for p, want := range tc.values {
				assert.Equal(t, want, readBack(t, p))
			}
		})
	}
	t.Run("read-only-resource", func(t *testing.T) {
		p := lwm2m.MustPath(3, 0, 0)
		err := env.srv.Write(reqCtx(t), ep, p, lwm2m.FormatText,
			[]lwm2m.Record{{Path: p, Value: lwm2m.StringValue("x")}}, lwm2m.WriteReplace)
		assert.True(t, errorx.IsCode(err, errorx.CodeFailedPrecondition), "写只读资源应返回 4.05：%v", err)
	})
}

// testExecute 执行温度传感器的「重置最小/最大值」（/3303/0/5605），并验证执行不可执行资源返回 4.05。
func testExecute(t *testing.T, env *spikeEnv, ep string) {
	require.NoError(t, env.srv.Execute(reqCtx(t), ep, lwm2m.MustPath(3303, 0, 5605), ""))
	c, err := env.srv.Read(reqCtx(t), ep, lwm2m.MustPath(3303, 0), lwm2m.FormatSenMLJSON)
	require.NoError(t, err)
	minV, okMin := c.Value(lwm2m.MustPath(3303, 0, 5601))
	maxV, okMax := c.Value(lwm2m.MustPath(3303, 0, 5602))
	require.True(t, okMin && okMax, "温度对象缺少最小/最大值：%v", c.Records)
	t.Logf("执行重置后 min=%s max=%s", minV.AsString(), maxV.AsString())

	err = env.srv.Execute(reqCtx(t), ep, lwm2m.MustPath(3, 0, 0), "")
	assert.True(t, errorx.IsCode(err, errorx.CodeFailedPrecondition), "执行只读资源应返回 4.05：%v", err)
}

// testObserve 观察 /3/0/13（当前时间，Leshan 每秒变化），三种格式各收至少 3 个通知后取消。
func testObserve(t *testing.T, env *spikeEnv, ep string) {
	currentTime := lwm2m.MustPath(3, 0, 13)
	for _, f := range []lwm2m.ContentFormat{lwm2m.FormatTLV, lwm2m.FormatSenMLJSON, lwm2m.FormatSenMLCBOR} {
		t.Run(f.String(), func(t *testing.T) {
			var mu sync.Mutex
			var got []lwm2m.Notification
			obs, err := env.srv.Observe(reqCtx(t), ep, currentTime, f, func(n lwm2m.Notification) {
				mu.Lock()
				defer mu.Unlock()
				got = append(got, n)
			})
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(got) >= 3
			}, waitEvent, tick, "未收到足够的通知")
			require.NoError(t, obs.Cancel(reqCtx(t)))

			mu.Lock()
			defer mu.Unlock()
			times := make([]int64, 0, len(got))
			for _, n := range got {
				require.NoError(t, n.Err)
				assert.Equal(t, f, n.Content.Format)
				v, ok := n.Content.Value(currentTime)
				require.True(t, ok)
				ts, err := v.AsInt()
				require.NoError(t, err)
				times = append(times, ts)
			}
			t.Logf("Observe %s 收到 %d 个通知，时间值 %v", f, len(got), times)
			assert.True(t, slices.IsSorted(times), "通知中的时间应单调不减")
			assert.Greater(t, times[len(times)-1], times[0], "通知应反映资源变化")
		})
	}
}

// testUpdate 验证两种 Update：客户端按通信周期自发更新；服务端写 Lifetime（/1/0/1）后客户端带新 lt 更新。
func testUpdate(t *testing.T, env *spikeEnv, ep string) {
	t.Run("periodic", func(t *testing.T) {
		require.Eventually(t, func() bool {
			return len(env.rec.matching(ep, lwm2m.EventUpdated)) >= 1
		}, waitEvent, tick, "Leshan 未按通信周期发送 Update")
	})
	t.Run("lifetime-write", func(t *testing.T) {
		p := lwm2m.MustPath(1, 0, 1)
		require.NoError(t, env.srv.Write(reqCtx(t), ep, p, lwm2m.FormatText,
			[]lwm2m.Record{{Path: p, Value: lwm2m.IntValue(120)}}, lwm2m.WriteReplace))
		require.Eventually(t, func() bool {
			updates := env.rec.matching(ep, lwm2m.EventUpdated)
			for i := range updates {
				if updates[i].Registration.Lifetime == 120*time.Second {
					return true
				}
			}
			return false
		}, waitEvent, tick, "写 Lifetime 后 Leshan 未发送带新 lt 的 Update")
		reg, ok := env.srv.Registry().ByEndpoint(ep)
		require.True(t, ok)
		assert.Equal(t, 120*time.Second, reg.Lifetime)
	})
}

// TestLeshanLifetimeExpiry 设备掉电（SIGKILL，不发送 Deregister）后，注册在 lifetime + 宽限期后被清理。
func TestLeshanLifetimeExpiry(t *testing.T) {
	t.Parallel()
	env := startServer(t)
	const ep = "spike-leshan-expiry"
	const lifetime = 10 * time.Second
	device := startLeshan(t, ep, hostURL("coap", env.srv.UDPAddr()), "-l", strconv.Itoa(int(lifetime.Seconds())))
	reg := waitRegistered(t, env, ep)
	require.Equal(t, lifetime, reg.Lifetime)

	device.signal(t, "SIGKILL")
	killedAt := time.Now()
	require.Eventually(t, func() bool {
		return len(env.rec.matching(ep, lwm2m.EventExpired)) == 1
	}, lifetime+waitEvent, tick, "注册未按 lifetime 过期")
	expired := env.rec.matching(ep, lwm2m.EventExpired)[0]
	assert.Empty(t, env.rec.matching(ep, lwm2m.EventDeregistered), "SIGKILL 不应产生 Deregister")
	last := expired.Registration.UpdatedAt
	t.Logf("最后一次注册/更新 %s，掉电 %s，过期事件 %s（距最后更新 %s）",
		last.Format(time.RFC3339Nano), killedAt.Format(time.RFC3339Nano), expired.At.Format(time.RFC3339Nano),
		expired.At.Sub(last))
	// 下界：不早于 lifetime；上界：lifetime + 宽限期 + 两个扫描间隔，再留 1 秒调度余量。
	elapsed := expired.At.Sub(last)
	assert.GreaterOrEqual(t, elapsed, lifetime, "不应早于 lifetime 过期")
	assert.LessOrEqual(t, elapsed, lifetime+expiryGrace+2*sweepInterval+time.Second, "过期明显滞后")
	_, ok := env.srv.Registry().ByEndpoint(ep)
	assert.False(t, ok)
}

func randomPSK(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 16)
	_, err := rand.Read(key)
	require.NoError(t, err)
	return key
}

// TestLeshanDTLSPSK 用 DTLS 1.2 + PSK（含 Connection ID）验证安全注册、读写、观察与注销。
func TestLeshanDTLSPSK(t *testing.T) {
	t.Parallel()
	env := startServer(t)
	const ep, identity = "spike-leshan-psk", "spike-leshan-psk-identity"
	key := randomPSK(t)
	require.NoError(t, env.psk.Add(lwm2m.PSKCredential{Identity: identity, Key: key, Endpoint: ep}))

	device := startLeshan(t, ep, hostURL("coaps", env.srv.DTLSAddr()),
		"-l", "300", "-i", identity, "-p", hex.EncodeToString(key), "-cid", "on")
	reg := waitRegistered(t, env, ep)
	assert.True(t, reg.Secure())
	assert.Equal(t, identity, reg.PSKIdentity)

	c, err := env.srv.Read(reqCtx(t), ep, lwm2m.MustPath(3, 0), lwm2m.FormatSenMLCBOR)
	require.NoError(t, err)
	v, ok := c.Value(lwm2m.MustPath(3, 0, 0))
	require.True(t, ok)
	assert.Equal(t, "Leshan Demo Device", v.AsString())

	p := lwm2m.MustPath(3, 0, 14)
	require.NoError(t, env.srv.Write(reqCtx(t), ep, p, lwm2m.FormatTLV,
		[]lwm2m.Record{{Path: p, Value: lwm2m.StringValue("+03:00")}}, lwm2m.WriteReplace))

	var mu sync.Mutex
	count := 0
	obs, err := env.srv.Observe(reqCtx(t), ep, lwm2m.MustPath(3, 0, 13), lwm2m.FormatTLV, func(n lwm2m.Notification) {
		mu.Lock()
		defer mu.Unlock()
		if n.Err == nil {
			count++
		}
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return count >= 2
	}, waitEvent, tick)
	require.NoError(t, obs.Cancel(reqCtx(t)))

	device.signal(t, "SIGTERM")
	require.Eventually(t, func() bool {
		return len(env.rec.matching(ep, lwm2m.EventDeregistered)) == 1
	}, waitEvent, tick, "DTLS 下 Leshan 退出时未发送 Deregister")
}

// TestLeshanDTLSRejections 验证安全绑定：PSK 错误时握手失败；已配置 PSK 的 endpoint 走非安全通道注册被拒绝（4.03）。
func TestLeshanDTLSRejections(t *testing.T) {
	t.Parallel()
	env := startServer(t)
	const ep, identity = "spike-leshan-reject", "spike-leshan-reject-identity"
	require.NoError(t, env.psk.Add(lwm2m.PSKCredential{Identity: identity, Key: randomPSK(t), Endpoint: ep}))

	startLeshan(t, ep+"-badkey", hostURL("coaps", env.srv.DTLSAddr()),
		"-i", identity, "-p", hex.EncodeToString(randomPSK(t)))
	startLeshan(t, ep, hostURL("coap", env.srv.UDPAddr()))

	require.Eventually(t, func() bool { return env.srv.HandshakeFailures() > 0 }, waitRegister, tick,
		"错误 PSK 应导致 DTLS 握手失败")
	require.Eventually(t, func() bool { return len(env.rec.matching(ep, lwm2m.EventRejected)) > 0 }, waitRegister, tick,
		"已配置 PSK 的 endpoint 走非安全通道注册应被拒绝")
	assert.Empty(t, env.srv.Registry().List(), "不应产生任何注册")
}

// dockerClient 返回 testcontainers 的 Docker 客户端，用例结束时关闭。
func dockerClient(t *testing.T) *testcontainers.DockerClient {
	t.Helper()
	cli, err := testcontainers.NewDockerClientWithOpts(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// bridgeGateway 返回 Docker 默认 bridge 网络的网关地址（即容器访问 host.docker.internal 时的宿主地址）。
func bridgeGateway(t *testing.T) string {
	t.Helper()
	res, err := dockerClient(t).NetworkInspect(context.Background(), "bridge", client.NetworkInspectOptions{})
	require.NoError(t, err)
	for _, c := range res.Network.IPAM.Config {
		if c.Gateway.Is4() {
			return c.Gateway.String()
		}
	}
	t.Fatal("bridge 网络没有 IPv4 网关")
	return ""
}

// TestLeshanDTLSCIDRebinding 模拟 NAT 重绑定：客户端源地址变化后，靠 DTLS Connection ID 继续使用原会话，
// 注册不变、下行可达。服务端 DTLS 绑定在 bridge 网关的具体地址上：绑定 0.0.0.0 时，宿主机多网卡会让
// 回包的源地址随路由变化（pion/dtls 不使用 IP_PKTINFO），客户端会把回包当作陌生对端丢弃（见 ADR-0021）。
func TestLeshanDTLSCIDRebinding(t *testing.T) {
	t.Parallel()
	gw := bridgeGateway(t)
	env := startServer(t, func(c *lwm2m.Config) {
		c.UDPAddr = ""
		c.DTLSAddr = net.JoinHostPort(gw, "0")
	})
	// 先创建目标网络：清理按注册的逆序执行，容器须先于网络删除。
	ctx := context.Background()
	nw, err := network.New(ctx, network.WithLabels(map[string]string{
		"com.docker.compose.project": composeProject,
		"iot.spike":                  "lwm2m",
	}))
	testcontainers.CleanupNetwork(t, nw)
	require.NoError(t, err)

	const ep, identity = "spike-leshan-cid", "spike-leshan-cid-identity"
	key := randomPSK(t)
	require.NoError(t, env.psk.Add(lwm2m.PSKCredential{Identity: identity, Key: key, Endpoint: ep}))
	// 通信周期 3 秒：换网后由客户端自发 Update 携带新源地址到达服务端。
	l := startLeshan(t, ep, hostURL("coaps", env.srv.DTLSAddr()),
		"-l", "300", "-i", identity, "-p", hex.EncodeToString(key), "-cid", "on", "-cp", "3")
	reg := waitRegistered(t, env, ep)

	cli := dockerClient(t)
	_, err = cli.NetworkConnect(ctx, nw.ID, client.NetworkConnectOptions{Container: l.ctr.GetContainerID()})
	require.NoError(t, err)
	_, err = cli.NetworkDisconnect(ctx, "bridge", client.NetworkDisconnectOptions{Container: l.ctr.GetContainerID(), Force: true})
	require.NoError(t, err)

	var moved lwm2m.Registration
	require.Eventually(t, func() bool {
		var ok bool
		moved, ok = env.srv.Registry().ByEndpoint(ep)
		return ok && moved.Addr != reg.Addr
	}, waitEvent, tick, "换网后未收到来自新地址的 Update")
	t.Logf("源地址 %s → %s", reg.Addr, moved.Addr)
	assert.Equal(t, reg.ID, moved.ID, "CID 下源地址变化不应产生新注册")
	assert.Empty(t, env.rec.matching(ep, lwm2m.EventReplaced))

	c, err := env.srv.Read(reqCtx(t), ep, lwm2m.MustPath(3, 0, 0), lwm2m.FormatText)
	require.NoError(t, err, "换网后下行应可达")
	v, _ := c.Value(lwm2m.MustPath(3, 0, 0))
	assert.Equal(t, "Leshan Demo Device", v.AsString())
}
