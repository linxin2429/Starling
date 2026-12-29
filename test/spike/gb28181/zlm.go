package gb28181

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ZLMediaKit 相关常量。
const (
	// ZLMDefaultVhost 是 ZLM 的默认虚拟主机。
	ZLMDefaultVhost = "__defaultVhost__"
	// ZLMRTPApp 是 openRtpServer 收流时使用的应用名。
	ZLMRTPApp = "rtp"

	zlmMaxResponse = 4 << 20
	zlmTypePS      = "1"
)

// ZLM 收流端口的 TCP 模式（openRtpServer 的 tcp_mode）。
const (
	// ZLMTCPModeNone 只收 UDP。
	ZLMTCPModeNone = 0
	// ZLMTCPModePassive ZLM 监听 TCP，等待设备连接（同时也接收 UDP）。
	ZLMTCPModePassive = 1
	// ZLMTCPModeActive ZLM 作为 TCP 客户端，通过 connectRtpServer 主动连接设备。
	ZLMTCPModeActive = 2
)

// ZLMCodeFailed 是 ZLM API 的通用业务失败码（如 stopSendRtp 找不到发送器）。
const ZLMCodeFailed = -1

// ErrZLM 是 ZLM API 返回非 0 code 时的哨兵错误，可用 errors.Is 判断。
var ErrZLM = errors.New("gb28181: zlm api error")

// ZLMError 是 ZLM API 返回的业务错误。
type ZLMError struct {
	// API 是接口路径。
	API string
	// Code 是 ZLM 返回的 code（-1 业务失败、-100 鉴权失败、-300 参数错误、-400 异常、-500 未找到）。
	Code int
	// Msg 是 ZLM 返回的 msg。
	Msg string
}

// Error 实现 error。
func (e *ZLMError) Error() string {
	return fmt.Sprintf("zlm %s: code=%d msg=%q", e.API, e.Code, e.Msg)
}

// Is 让 errors.Is(err, ErrZLM) 成立。
func (e *ZLMError) Is(target error) bool { return target == ErrZLM }

// ZLMClient 是 ZLMediaKit HTTP API 客户端。所有请求使用 POST 表单，secret 放在请求体中而不是 URL，
// 避免出现在代理与访问日志里。
type ZLMClient struct {
	base   *url.URL
	secret string
	http   *http.Client
}

// NewZLMClient 创建客户端。baseURL 形如 http://127.0.0.1:8080；httpClient 为 nil 时使用 http.DefaultClient。
func NewZLMClient(baseURL, secret string, httpClient *http.Client) (*ZLMClient, error) {
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("gb28181: invalid zlm base url %q", baseURL)
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &ZLMClient{base: u, secret: secret, http: httpClient}, nil
}

// BaseURL 返回 API 基础地址。
func (c *ZLMClient) BaseURL() string { return c.base.String() }

// ZLMVersion 是 version 接口的返回。
type ZLMVersion struct {
	BranchName string `json:"branchName"`
	BuildTime  string `json:"buildTime"`
	CommitHash string `json:"commitHash"`
}

// Version 查询 ZLM 版本，也可用于探活与校验 secret。
func (c *ZLMClient) Version(ctx context.Context) (ZLMVersion, error) {
	var out struct {
		Data ZLMVersion `json:"data"`
	}
	err := c.call(ctx, "version", url.Values{}, &out)
	return out.Data, err
}

// OpenRTPServerRequest 是 openRtpServer 参数。
type OpenRTPServerRequest struct {
	// StreamID 是收流后的流 ID（app 固定为 rtp）。
	StreamID string
	// SSRC 非 0 时只接收该 SSRC 的 RTP 包，其余丢弃。
	SSRC uint32
	// TCPMode 见 ZLMTCPMode* 常量。
	TCPMode int
	// Port 为 0 时由 ZLM 在 rtp_proxy.port_range 中分配。
	Port int
}

// OpenRTPServer 打开收流端口，返回端口号。
func (c *ZLMClient) OpenRTPServer(ctx context.Context, req OpenRTPServerRequest) (int, error) {
	v := url.Values{}
	v.Set("port", strconv.Itoa(req.Port))
	v.Set("stream_id", req.StreamID)
	v.Set("tcp_mode", strconv.Itoa(req.TCPMode))
	if req.SSRC != 0 {
		v.Set("ssrc", strconv.FormatUint(uint64(req.SSRC), 10))
	}
	var out struct {
		Port int `json:"port"`
	}
	if err := c.call(ctx, "openRtpServer", v, &out); err != nil {
		return 0, err
	}
	return out.Port, nil
}

// ConnectRTPServer 让 tcp_mode=2 的收流端口主动连接设备（TCP 主动模式）。
func (c *ZLMClient) ConnectRTPServer(ctx context.Context, streamID, host string, port int) error {
	v := url.Values{}
	v.Set("stream_id", streamID)
	v.Set("dst_url", host)
	v.Set("dst_port", strconv.Itoa(port))
	return c.call(ctx, "connectRtpServer", v, nil)
}

// UpdateRTPServerSSRC 修改收流端口的 SSRC 过滤值（设备应答中的 y= 与邀请不一致时使用）。
func (c *ZLMClient) UpdateRTPServerSSRC(ctx context.Context, streamID string, ssrc uint32) error {
	v := url.Values{}
	v.Set("stream_id", streamID)
	v.Set("ssrc", strconv.FormatUint(uint64(ssrc), 10))
	return c.call(ctx, "updateRtpServerSSRC", v, nil)
}

// CloseRTPServer 关闭收流端口，返回是否命中。
func (c *ZLMClient) CloseRTPServer(ctx context.Context, streamID string) (bool, error) {
	v := url.Values{}
	v.Set("stream_id", streamID)
	var out struct {
		Hit int `json:"hit"`
	}
	if err := c.call(ctx, "closeRtpServer", v, &out); err != nil {
		return false, err
	}
	return out.Hit > 0, nil
}

// SendRTPRequest 是 startSendRtp / startSendRtpPassive 的参数（发送 PS 封装）。
type SendRTPRequest struct {
	// App、Stream 是源流（vhost 固定为默认值）。
	App    string
	Stream string
	// SSRC 是十进制 SSRC。
	SSRC string
	// DstHost、DstPort 是接收端地址（被动模式不需要）。
	DstHost string
	DstPort int
	// UDP 为 true 时用 UDP，否则用 TCP（RFC 4571 分帧）。
	UDP bool
	// SrcPort 非 0 时绑定本端端口（让 SDP 中声明的端口与实际一致）。
	SrcPort int
}

// StartSendRTP 主动发送：UDP 直接发往目标，TCP 主动连接目标后发送。返回本端端口。
func (c *ZLMClient) StartSendRTP(ctx context.Context, req SendRTPRequest) (int, error) {
	v := req.values()
	v.Set("dst_url", req.DstHost)
	v.Set("dst_port", strconv.Itoa(req.DstPort))
	return c.sendRTP(ctx, "startSendRtp", v)
}

// StartSendRTPPassive 被动发送：在本端监听 TCP，等待接收端连接后发送。返回监听端口。
func (c *ZLMClient) StartSendRTPPassive(ctx context.Context, req SendRTPRequest) (int, error) {
	return c.sendRTP(ctx, "startSendRtpPassive", req.values())
}

// StopSendRTP 停止指定 SSRC 的发送；ssrc 为空时停止该流的全部发送。
func (c *ZLMClient) StopSendRTP(ctx context.Context, app, stream, ssrc string) error {
	v := url.Values{}
	v.Set("vhost", ZLMDefaultVhost)
	v.Set("app", app)
	v.Set("stream", stream)
	if ssrc != "" {
		v.Set("ssrc", ssrc)
	}
	return c.call(ctx, "stopSendRtp", v, nil)
}

func (r SendRTPRequest) values() url.Values {
	v := url.Values{}
	v.Set("vhost", ZLMDefaultVhost)
	v.Set("app", r.App)
	v.Set("stream", r.Stream)
	v.Set("ssrc", r.SSRC)
	v.Set("type", zlmTypePS)
	if r.UDP {
		v.Set("is_udp", "1")
	} else {
		v.Set("is_udp", "0")
	}
	if r.SrcPort != 0 {
		v.Set("src_port", strconv.Itoa(r.SrcPort))
	}
	return v
}

func (c *ZLMClient) sendRTP(ctx context.Context, api string, v url.Values) (int, error) {
	var out struct {
		LocalPort int `json:"local_port"`
	}
	if err := c.call(ctx, api, v, &out); err != nil {
		return 0, err
	}
	return out.LocalPort, nil
}

// ZLMTrack 是媒体流中的一条轨道。
type ZLMTrack struct {
	CodecID     int     `json:"codec_id"`
	CodecIDName string  `json:"codec_id_name"`
	CodecType   int     `json:"codec_type"`
	Ready       bool    `json:"ready"`
	Width       int     `json:"width"`
	Height      int     `json:"height"`
	FPS         float64 `json:"fps"`
	SampleRate  int     `json:"sample_rate"`
}

// ZLMMediaInfo 是 getMediaList 的一条记录（同一路流按协议 schema 各一条）。
type ZLMMediaInfo struct {
	App           string     `json:"app"`
	Stream        string     `json:"stream"`
	Schema        string     `json:"schema"`
	Vhost         string     `json:"vhost"`
	OriginType    int        `json:"originType"`
	OriginTypeStr string     `json:"originTypeStr"`
	AliveSecond   int        `json:"aliveSecond"`
	BytesSpeed    int        `json:"bytesSpeed"`
	ReaderCount   int        `json:"readerCount"`
	Tracks        []ZLMTrack `json:"tracks"`
}

// GetMediaList 查询流列表；app、stream、schema 为空表示不过滤。
func (c *ZLMClient) GetMediaList(ctx context.Context, app, stream, schema string) ([]ZLMMediaInfo, error) {
	v := url.Values{}
	v.Set("vhost", ZLMDefaultVhost)
	setIfNotEmpty(v, "app", app)
	setIfNotEmpty(v, "stream", stream)
	setIfNotEmpty(v, "schema", schema)
	var out struct {
		Data []ZLMMediaInfo `json:"data"`
	}
	if err := c.call(ctx, "getMediaList", v, &out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

// IsMediaOnline 查询指定协议下的流是否在线。
func (c *ZLMClient) IsMediaOnline(ctx context.Context, schema, app, stream string) (bool, error) {
	v := url.Values{}
	v.Set("schema", schema)
	v.Set("vhost", ZLMDefaultVhost)
	v.Set("app", app)
	v.Set("stream", stream)
	var out struct {
		Online bool `json:"online"`
	}
	if err := c.call(ctx, "isMediaOnline", v, &out); err != nil {
		return false, err
	}
	return out.Online, nil
}

// FLVURL 返回流的 HTTP-FLV 播放地址。
func (c *ZLMClient) FLVURL(app, stream string) string {
	return c.base.JoinPath(url.PathEscape(app), url.PathEscape(stream+".live.flv")).String()
}

func (c *ZLMClient) call(ctx context.Context, api string, params url.Values, out any) error {
	params.Set("secret", c.secret)
	endpoint := c.base.JoinPath("index", "api", url.PathEscape(api)).String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(params.Encode()))
	if err != nil {
		return fmt.Errorf("gb28181: build zlm request %s: %w", api, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("gb28181: zlm %s: %w", api, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, zlmMaxResponse))
	if err != nil {
		return fmt.Errorf("gb28181: read zlm %s response: %w", api, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("gb28181: zlm %s: http status %d", api, resp.StatusCode)
	}
	var head struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return fmt.Errorf("gb28181: decode zlm %s response: %w", api, err)
	}
	if head.Code != 0 {
		return &ZLMError{API: api, Code: head.Code, Msg: head.Msg}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("gb28181: decode zlm %s payload: %w", api, err)
	}
	return nil
}

func setIfNotEmpty(v url.Values, key, value string) {
	if value != "" {
		v.Set(key, value)
	}
}
