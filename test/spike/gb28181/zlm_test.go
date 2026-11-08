package gb28181

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeZLM 记录收到的 API 调用，并按路径返回预设响应。
type fakeZLM struct {
	mu        sync.Mutex
	calls     []zlmCall
	responses map[string]any
	status    int
}

type zlmCall struct {
	api  string
	form url.Values
}

func (f *fakeZLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	api := r.URL.Path[len("/index/api/"):]
	f.mu.Lock()
	f.calls = append(f.calls, zlmCall{api: api, form: r.PostForm})
	resp, ok := f.responses[api]
	status := f.status
	f.mu.Unlock()
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	if !ok {
		resp = map[string]any{"code": 0}
	}
	if raw, isRaw := resp.(string); isRaw {
		_, _ = w.Write([]byte(raw))
		return
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (f *fakeZLM) last() zlmCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

func newFakeZLM(t *testing.T, responses map[string]any) (*fakeZLM, *ZLMClient) {
	t.Helper()
	f := &fakeZLM{responses: responses}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c, err := NewZLMClient(srv.URL, "s3cr3t", srv.Client())
	require.NoError(t, err)
	return f, c
}

func TestNewZLMClientValidation(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"", "ftp://x", "http://", "://bad"} {
		_, err := NewZLMClient(raw, "s", nil)
		require.Error(t, err, raw)
	}
	c, err := NewZLMClient("http://127.0.0.1:8080", "s", nil)
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", c.BaseURL())
	assert.Equal(t, "http://127.0.0.1:8080/rtp/0BEBC201.live.flv", c.FLVURL("rtp", "0BEBC201"))
}

func TestZLMClientCalls(t *testing.T) {
	t.Parallel()
	f, c := newFakeZLM(t, map[string]any{
		"version":             map[string]any{"code": 0, "data": map[string]any{"commitHash": "fb32657"}},
		"openRtpServer":       map[string]any{"code": 0, "port": 30012},
		"startSendRtp":        map[string]any{"code": 0, "local_port": 15061},
		"startSendRtpPassive": map[string]any{"code": 0, "local_port": 30036},
		"closeRtpServer":      map[string]any{"code": 0, "hit": 1},
		"isMediaOnline":       map[string]any{"code": 0, "online": true},
		"getMediaList": map[string]any{"code": 0, "data": []map[string]any{{
			"app": "rtp", "stream": "0BEBC201", "schema": "rtmp", "originTypeStr": "rtp_push",
			"tracks": []map[string]any{{"codec_id_name": "H264", "codec_type": 0, "ready": true, "width": 640}},
		}}},
	})
	ctx := t.Context()

	v, err := c.Version(ctx)
	require.NoError(t, err)
	assert.Equal(t, "fb32657", v.CommitHash)
	assert.Equal(t, "s3cr3t", f.last().form.Get("secret"))

	port, err := c.OpenRTPServer(ctx, OpenRTPServerRequest{StreamID: "0BEBC201", SSRC: 200000001, TCPMode: 1})
	require.NoError(t, err)
	assert.Equal(t, 30012, port)
	assert.Equal(t, url.Values{
		"port": {"0"}, "stream_id": {"0BEBC201"}, "tcp_mode": {"1"}, "ssrc": {"200000001"},
		"secret": {"s3cr3t"},
	}, f.last().form)

	local, err := c.StartSendRTP(ctx, SendRTPRequest{
		App: "live", Stream: "camera", SSRC: "0200000001",
		DstHost: "172.20.0.2", DstPort: 30012, UDP: true, SrcPort: 15061,
	})
	require.NoError(t, err)
	assert.Equal(t, 15061, local)
	form := f.last().form
	assert.Equal(t, "1", form.Get("is_udp"))
	assert.Equal(t, "1", form.Get("type"))
	assert.Equal(t, "15061", form.Get("src_port"))
	assert.Equal(t, "172.20.0.2", form.Get("dst_url"))

	local, err = c.StartSendRTPPassive(ctx, SendRTPRequest{App: "live", Stream: "camera", SSRC: "0200000002"})
	require.NoError(t, err)
	assert.Equal(t, 30036, local)
	assert.Equal(t, "0", f.last().form.Get("is_udp"))
	assert.Empty(t, f.last().form.Get("dst_url"))

	require.NoError(t, c.ConnectRTPServer(ctx, "0BEBC202", "172.20.0.3", 30036))
	assert.Equal(t, "connectRtpServer", f.last().api)
	require.NoError(t, c.UpdateRTPServerSSRC(ctx, "0BEBC202", 7))
	assert.Equal(t, "7", f.last().form.Get("ssrc"))
	require.NoError(t, c.StopSendRTP(ctx, "live", "camera", "0200000001"))
	assert.Equal(t, "0200000001", f.last().form.Get("ssrc"))
	require.NoError(t, c.StopSendRTP(ctx, "live", "camera", ""))
	assert.False(t, f.last().form.Has("ssrc"))

	hit, err := c.CloseRTPServer(ctx, "0BEBC201")
	require.NoError(t, err)
	assert.True(t, hit)

	online, err := c.IsMediaOnline(ctx, "rtsp", "rtp", "0BEBC201")
	require.NoError(t, err)
	assert.True(t, online)

	list, err := c.GetMediaList(ctx, "rtp", "0BEBC201", "")
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "H264", list[0].Tracks[0].CodecIDName)
	assert.False(t, f.last().form.Has("schema"))

	sm := ZLMMediaServer{Client: c}
	_, err = sm.OpenRTPServer(ctx, "X", 1, PlayMode("bogus"))
	require.Error(t, err)
}

func TestZLMClientErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		response any
		status   int
		isZLM    bool
	}{
		{name: "api error", response: map[string]any{"code": -500, "msg": "can not find the stream"}, isZLM: true},
		{name: "auth error", response: map[string]any{"code": -100, "msg": "secret error"}, isZLM: true},
		{name: "http error", status: http.StatusInternalServerError},
		{name: "not json", response: "<html>"},
		{name: "bad payload", response: `{"code":0,"port":"x"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, c := newFakeZLM(t, map[string]any{"openRtpServer": tt.response})
			f.status = tt.status
			_, err := c.OpenRTPServer(t.Context(), OpenRTPServerRequest{StreamID: "x"})
			require.Error(t, err)
			assert.Equal(t, tt.isZLM, errors.Is(err, ErrZLM))
			var zerr *ZLMError
			if tt.isZLM {
				require.ErrorAs(t, err, &zerr)
				assert.Contains(t, zerr.Error(), "openRtpServer")
			}
		})
	}
}

func TestZLMClientTransportError(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.NotFoundHandler())
	c, err := NewZLMClient(srv.URL, "s", srv.Client())
	require.NoError(t, err)
	srv.Close()
	_, err = c.Version(t.Context())
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrZLM))
}

// TestZLMSenderStopAlreadyStopped 验证对端先断开 TCP 媒体连接、发送器已被 ZLM 自动移除时，
// stopSendRtp 的 code=-1 视为已停止；其他错误照常返回。
func TestZLMSenderStopAlreadyStopped(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		resp    any
		wantErr bool
	}{
		{name: "stopped", resp: map[string]any{"code": 0}},
		{name: "already removed", resp: map[string]any{"code": ZLMCodeFailed, "msg": "stopSendRtp failed"}},
		{name: "auth failed", resp: map[string]any{"code": -100, "msg": "secret error"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, c := newFakeZLM(t, map[string]any{"stopSendRtp": tt.resp})
			err := ZLMSender{Client: c, App: "live", Stream: "camera"}.Stop(t.Context(), "ch", "0340200001")
			assert.Equal(t, "0340200001", f.last().form.Get("ssrc"))
			if tt.wantErr {
				require.ErrorIs(t, err, ErrZLM)
				return
			}
			require.NoError(t, err)
		})
	}
}
