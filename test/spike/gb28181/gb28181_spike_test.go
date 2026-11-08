//go:build spike

package gb28181

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 端到端验证：真实 sipgo 信令 + 两个真实 ZLMediaKit（主 ZLM 收流、ZLM-2 模拟摄像头）。
// 由 make spike-gb28181（test/spike/gb28181/run.sh）启动 compose 并注入以下环境变量后运行。
const (
	envMainAPI = "IOT_SPIKE_ZLM_MAIN_API"
	envCamAPI  = "IOT_SPIKE_ZLM_CAM_API"
	envMainIP  = "IOT_SPIKE_ZLM_MAIN_IP"
	envCamIP   = "IOT_SPIKE_ZLM_CAM_IP"
	envSecret  = "IOT_SPIKE_ZLM_SECRET"

	spikeDeviceTCP = "34020000001320000002"
	spikeNVR       = "34020000001180000001"
	camApp         = "live"
	camStream      = "camera"
	spikeChannels  = 12

	onlineTimeout = 20 * time.Second
	flvTimeout    = 20 * time.Second
	pollInterval  = 50 * time.Millisecond
	// onlinePollInterval 是等待流上线的轮询间隔，决定「INVITE→主 ZLM 在线」耗时的测量分辨率。
	onlinePollInterval = 5 * time.Millisecond
	// answeredSSRC 是模拟设备不按平台分配、自行在应答 y= 中给出的 SSRC。
	answeredSSRC = "0402009876"
	// minVideoTags 是判定可播放时至少读取的视频标签数（25fps 下约 2 秒）。
	minVideoTags = 50
)

type spikeEnv struct {
	main, cam       *ZLMClient
	mainIP, camIP   string
	secret          string
	httpClient      *http.Client
	logger          *slog.Logger
	results         *spikeResults
	platform        *Platform
	passwords       map[string]string
	platformAddress string
}

// spikeResults 汇总实测数据，测试结束时输出，写入 ADR-0022。
type spikeResults struct {
	mu   sync.Mutex
	rows []string
}

func (r *spikeResults) add(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows = append(r.rows, fmt.Sprintf(format, args...))
}

func loadSpikeEnv(t *testing.T) *spikeEnv {
	t.Helper()
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Fatalf("缺少环境变量 %s：请通过 make spike-gb28181 运行", k)
		}
		return v
	}
	env := &spikeEnv{
		mainIP: get(envMainIP), camIP: get(envCamIP), secret: get(envSecret),
		httpClient: &http.Client{Timeout: 30 * time.Second},
		logger:     slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelWarn})),
		results:    &spikeResults{},
		passwords:  map[string]string{testDeviceID: "spike-udp-device", spikeDeviceTCP: "spike-tcp-device"},
	}
	var err error
	env.main, err = NewZLMClient(get(envMainAPI), env.secret, env.httpClient)
	require.NoError(t, err)
	env.cam, err = NewZLMClient(get(envCamAPI), env.secret, env.httpClient)
	require.NoError(t, err)
	return env
}

func TestSpikeGB28181(t *testing.T) {
	env := loadSpikeEnv(t)
	ctx := t.Context()

	for name, c := range map[string]*ZLMClient{"zlm-main": env.main, "zlm-cam": env.cam} {
		v, err := c.Version(ctx)
		require.NoError(t, err, name)
		env.results.add("%s 版本：branch=%s commit=%s build=%s", name, v.BranchName, v.CommitHash, v.BuildTime)
	}
	online, err := env.cam.IsMediaOnline(ctx, "rtsp", camApp, camStream)
	require.NoError(t, err)
	require.True(t, online, "ffmpeg 测试源应已推到 zlm-cam")

	t.Run("WrongSecretRejected", func(t *testing.T) {
		bad, err := NewZLMClient(env.main.BaseURL(), "wrong-secret", env.httpClient)
		require.NoError(t, err)
		_, err = bad.Version(t.Context())
		var zerr *ZLMError
		require.ErrorAs(t, err, &zerr)
		assert.Equal(t, -100, zerr.Code)
	})

	p, err := NewPlatform(ctx, PlatformConfig{
		ID: testPlatformID, Host: "127.0.0.1", NonceKey: []byte("spike-nonce-key-" + env.secret),
		Media: ZLMMediaServer{Client: env.main}, MediaIP: env.mainIP, Logger: env.logger,
		Passwords: func(id string) (string, bool) {
			pw, ok := env.passwords[id]
			return pw, ok
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, p.Close()) })
	env.platform, env.platformAddress = p, p.Addr()

	t.Run("UDPSignaling", func(t *testing.T) { runDeviceScenario(t, env, testDeviceID, SignalUDP) })
	t.Run("TCPSignaling", func(t *testing.T) { runDeviceScenario(t, env, spikeDeviceTCP, SignalTCP) })
	t.Run("SSRCMismatchDropped", func(t *testing.T) { runSSRCMismatch(t, env) })

	t.Log("实测结果：\n  " + strings.Join(env.results.rows, "\n  "))
}

func newSpikeDevice(t *testing.T, env *spikeEnv, id, transport string) *Device {
	t.Helper()
	channels := make([]CatalogItem, 0, spikeChannels)
	for i := range spikeChannels {
		channels = append(channels, CatalogItem{
			DeviceID: fmt.Sprintf("340200000013100001%02d", i+1), Name: fmt.Sprintf("园区东门%02d号摄像机", i+1),
			Manufacturer: "模拟厂商", Model: "SIM-IPC-2026", Owner: "技术验证", CivilCode: "3402000000",
			Address: "深圳市南山区科技园", ParentID: spikeNVR, Status: "ON",
		})
	}
	d, err := NewDevice(t.Context(), DeviceConfig{
		ID: id, Password: env.passwords[id], ServerID: testPlatformID, ServerRealm: testRealm,
		ServerAddr: env.platformAddress, Transport: transport, Host: "127.0.0.1", Channels: channels,
		Media: ZLMSender{Client: env.cam, App: camApp, Stream: camStream}, MediaIP: env.camIP, Logger: env.logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, d.Close()) })
	return d
}

func runDeviceScenario(t *testing.T, env *spikeEnv, deviceID, transport string) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	d := newSpikeDevice(t, env, deviceID, transport)
	p := env.platform

	before := p.Stats()
	start := time.Now()
	require.NoError(t, d.Register(ctx))
	env.results.add("[%s] 注册（401 质询 + 摘要认证）耗时 %v", transport, time.Since(start).Round(time.Millisecond))
	after := p.Stats()
	assert.Equal(t, before.Challenges+1, after.Challenges)
	assert.Equal(t, before.Registrations+1, after.Registrations)
	dev, ok := p.Device(deviceID)
	require.True(t, ok)
	assert.Equal(t, transport, dev.Transport)

	require.NoError(t, d.Keepalive(ctx))
	dev, _ = p.Device(deviceID)
	assert.Equal(t, 1, dev.Keepalives)

	start = time.Now()
	pagesBefore := p.Stats().CatalogPages
	items, err := p.QueryCatalog(ctx, deviceID)
	require.NoError(t, err)
	require.Len(t, items, spikeChannels)
	assert.Equal(t, "园区东门01号摄像机", items[0].Name, "GB2312 中文往返")
	pages := p.Stats().CatalogPages - pagesBefore
	env.results.add("[%s] 目录查询 %d 条（GB2312），分 %d 条 MESSAGE，耗时 %v", transport, len(items), pages,
		time.Since(start).Round(time.Millisecond))
	if transport == SignalUDP {
		assert.Greater(t, pages, int64(1))
	}

	channel := items[0].DeviceID
	modes := []PlayMode{PlayUDP, PlayTCPPassive, PlayTCPActive}
	if transport == SignalTCP {
		modes = []PlayMode{PlayTCPPassive}
	}
	for _, mode := range modes {
		t.Run(string(mode), func(t *testing.T) { playAndVerify(t, env, deviceID, channel, mode, transport) })
	}
	if transport == SignalUDP {
		t.Run("AnswerSSRCChanged", func(t *testing.T) {
			// 设备应答的 SSRC 与邀请不同：平台调用 updateRtpServerSSRC，主 ZLM 按新 SSRC 收流。
			d.SetAnswerSSRC(answeredSSRC)
			defer d.SetAnswerSSRC("")
			for _, mode := range []PlayMode{PlayUDP, PlayTCPPassive} {
				sess := playAndVerify(t, env, deviceID, channel, mode, transport)
				assert.Equal(t, answeredSSRC, sess.SSRC)
				assert.NotEqual(t, answeredSSRC, sess.Offer.SSRC)
				env.results.add("[%s 信令] %-11s 应答 SSRC %s ≠ 邀请 SSRC %s：updateRtpServerSSRC 后流 %s 正常上线并可播放",
					transport, mode, sess.SSRC, sess.Offer.SSRC, sess.StreamID)
			}
		})
		t.Run("Concurrent", func(t *testing.T) { playConcurrent(t, env, deviceID, items) })
	}

	require.NoError(t, d.Unregister(ctx))
	_, ok = p.Device(deviceID)
	assert.False(t, ok)
}

// playAndVerify 点播一路流并验证：主 ZLM 上流在线、轨道正确、HTTP-FLV 可播放、BYE 后下线。
func playAndVerify(t *testing.T, env *spikeEnv, deviceID, channel string, mode PlayMode, transport string) *PlaySession {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	start := time.Now()
	sess, err := env.platform.Play(ctx, deviceID, channel, mode)
	require.NoError(t, err)

	info := waitStreamOnline(ctx, t, env.main, sess.StreamID)
	onlineDur := time.Since(start)
	assert.Equal(t, "rtp_push", info.OriginTypeStr)
	codecs := trackCodecs(info)
	assert.Contains(t, codecs, "H264")
	assert.Contains(t, codecs, "PCMA")

	stats := pullFLV(ctx, t, env.httpClient, env.main.FLVURL(ZLMRTPApp, sess.StreamID))
	assert.Equal(t, byte(FLVCodecAVC), stats.VideoCodec)
	assert.Positive(t, stats.AudioTags)

	require.NoError(t, sess.Stop(ctx))
	require.Eventually(t, func() bool {
		online, err := env.main.IsMediaOnline(ctx, "rtsp", ZLMRTPApp, sess.StreamID)
		return err == nil && !online
	}, onlineTimeout, pollInterval, "BYE 并关闭收流端口后流应下线")
	env.results.add("[%s 信令] %-11s INVITE→ACK %v，INVITE→主 ZLM 在线 %v，FLV 首个可播放关键帧 %v，"+
		"轨道 %v，SDP 应答 %s:%d setup=%q", transport, mode, sess.InviteToAck.Round(time.Millisecond),
		onlineDur.Round(time.Millisecond), stats.firstPlayable.Round(time.Millisecond), codecs, sess.Answer.IP,
		sess.Answer.Port, sess.Answer.Setup)
	return sess
}

// playConcurrent 同时对多个通道发起点播（三种传输模式混合），验证 SSRC/端口分配互不干扰。
func playConcurrent(t *testing.T, env *spikeEnv, deviceID string, items []CatalogItem) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	modes := []PlayMode{PlayUDP, PlayTCPPassive, PlayTCPActive, PlayUDP, PlayTCPPassive, PlayTCPActive}
	sessions := make([]*PlaySession, len(modes))
	errs := make([]error, len(modes))
	var wg sync.WaitGroup
	start := time.Now()
	for i, mode := range modes {
		wg.Go(func() {
			sessions[i], errs[i] = env.platform.Play(ctx, deviceID, items[i].DeviceID, mode)
		})
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	seen := map[string]bool{}
	for _, s := range sessions {
		require.False(t, seen[s.SSRC], "SSRC 必须唯一")
		seen[s.SSRC] = true
		waitStreamOnline(ctx, t, env.main, s.StreamID)
	}
	env.results.add("[UDP 信令] %d 路并发点播（UDP/TCP 被动/TCP 主动混合）全部在线耗时 %v", len(modes),
		time.Since(start).Round(time.Millisecond))
	for _, s := range sessions {
		require.NoError(t, s.Stop(ctx))
	}
	require.Eventually(t, func() bool {
		list, err := env.main.GetMediaList(ctx, ZLMRTPApp, "", "")
		return err == nil && len(list) == 0
	}, onlineTimeout, pollInterval)
}

// runSSRCMismatch 验证收流端口的 SSRC 过滤：发送端使用错误 SSRC 时主 ZLM 丢弃数据，流不会上线。
func runSSRCMismatch(t *testing.T, env *spikeEnv) {
	ctx := t.Context()
	const streamID = "SSRCTEST"
	port, err := env.main.OpenRTPServer(ctx, OpenRTPServerRequest{StreamID: streamID, SSRC: 200009999})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = env.main.CloseRTPServer(context.WithoutCancel(ctx), streamID)
		_ = env.cam.StopSendRTP(context.WithoutCancel(ctx), camApp, camStream, "0200008888")
	})
	_, err = env.cam.StartSendRTP(ctx, SendRTPRequest{
		App: camApp, Stream: camStream, SSRC: "0200008888", DstHost: env.mainIP, DstPort: port, UDP: true,
	})
	require.NoError(t, err)
	require.Never(t, func() bool {
		online, err := env.main.IsMediaOnline(ctx, "rtsp", ZLMRTPApp, streamID)
		return err == nil && online
	}, 3*time.Second, 100*time.Millisecond, "SSRC 不匹配的 RTP 应被丢弃")
	env.results.add("SSRC 过滤：openRtpServer(ssrc=200009999) 收到 ssrc=200008888 的 UDP RTP，3 秒内未上线（被丢弃）")
}

func waitStreamOnline(ctx context.Context, t *testing.T, c *ZLMClient, streamID string) ZLMMediaInfo {
	t.Helper()
	var info ZLMMediaInfo
	require.Eventually(t, func() bool {
		list, err := c.GetMediaList(ctx, ZLMRTPApp, streamID, "rtmp")
		if err != nil || len(list) == 0 {
			return false
		}
		for _, tr := range list[0].Tracks {
			if !tr.Ready {
				return false
			}
		}
		info = list[0]
		return len(info.Tracks) >= 2
	}, onlineTimeout, onlinePollInterval, "主 ZLM 上的流 %s 应在线且轨道就绪", streamID)
	return info
}

func trackCodecs(info ZLMMediaInfo) []string {
	out := make([]string, 0, len(info.Tracks))
	for _, tr := range info.Tracks {
		out = append(out, tr.CodecIDName)
	}
	return out
}

type flvResult struct {
	FLVStats
	firstPlayable time.Duration
}

// pullFLV 拉取 HTTP-FLV，直到收到序列头 + 关键帧且累计足够的视频标签。
func pullFLV(ctx context.Context, t *testing.T, client *http.Client, url string) flvResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, flvTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	require.NoError(t, err)
	start := time.Now()
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	r, err := NewFLVReader(resp.Body)
	require.NoError(t, err)
	require.True(t, r.HasVideo())
	var res flvResult
	for res.VideoTags < minVideoTags || !res.Playable() {
		tag, err := r.Next()
		if errors.Is(err, io.EOF) {
			t.Fatalf("FLV 提前结束：%+v", res.FLVStats)
		}
		require.NoError(t, err)
		res.Add(tag)
		if res.Playable() && res.firstPlayable == 0 {
			res.firstPlayable = time.Since(start)
		}
	}
	return res
}
