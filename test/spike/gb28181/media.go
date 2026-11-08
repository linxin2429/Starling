package gb28181

import (
	"context"
	"errors"
	"fmt"
)

// PlayMode 是点播的媒体传输模式（从平台视角描述）。
type PlayMode string

// 点播媒体传输模式。
const (
	// PlayUDP 设备通过 UDP 向平台媒体端口推送 RTP。
	PlayUDP PlayMode = "udp"
	// PlayTCPPassive 平台媒体端口被动监听 TCP，设备主动连接后推送（a=setup:passive）。
	PlayTCPPassive PlayMode = "tcp-passive"
	// PlayTCPActive 设备被动监听 TCP，平台媒体服务主动连接设备拉取（a=setup:active）。
	PlayTCPActive PlayMode = "tcp-active"
)

// zlmTCPMode 返回 openRtpServer 所需的 tcp_mode。
func (m PlayMode) zlmTCPMode() (int, error) {
	switch m {
	case PlayUDP:
		return ZLMTCPModeNone, nil
	case PlayTCPPassive:
		return ZLMTCPModePassive, nil
	case PlayTCPActive:
		return ZLMTCPModeActive, nil
	default:
		return 0, fmt.Errorf("gb28181: unknown play mode %q", m)
	}
}

// offer 返回平台邀请 SDP 中的传输协议与 setup 角色。
func (m PlayMode) offer() (MediaTransport, string) {
	switch m {
	case PlayTCPPassive:
		return TransportTCP, SetupPassive
	case PlayTCPActive:
		return TransportTCP, SetupActive
	default:
		return TransportUDP, ""
	}
}

// MediaServer 是平台侧的收流媒体服务抽象（生产中对应被 video 调度的 ZLM 节点）。
type MediaServer interface {
	// OpenRTPServer 为一路点播打开收流端口，只接收指定 SSRC。
	OpenRTPServer(ctx context.Context, streamID string, ssrc uint32, mode PlayMode) (port int, err error)
	// UpdateSSRC 在设备应答的 SSRC 与邀请不一致时更新过滤值。
	UpdateSSRC(ctx context.Context, streamID string, ssrc uint32) error
	// ConnectRTPServer 在 TCP 主动模式下主动连接设备的媒体端口。
	ConnectRTPServer(ctx context.Context, streamID, host string, port int) error
	// CloseRTPServer 关闭收流端口。
	CloseRTPServer(ctx context.Context, streamID string) error
}

// MediaSender 是设备侧的发流抽象（模拟设备通过它让 ZLM-2 推送 PS 流）。
type MediaSender interface {
	// Listen 在本端监听 TCP 并返回端口，等待平台连接后发送（平台 TCP 主动模式）。
	Listen(ctx context.Context, channelID, ssrc string) (port int, err error)
	// Send 主动向平台发送：udp=true 为 UDP，否则为 TCP 主动连接。srcPort 为 0 时由发送端自选。
	Send(ctx context.Context, channelID, ssrc, host string, port int, udp bool, srcPort int) error
	// Stop 停止发送。
	Stop(ctx context.Context, channelID, ssrc string) error
}

// ZLMMediaServer 用 ZLMClient 实现 MediaServer。
type ZLMMediaServer struct {
	Client *ZLMClient
}

// OpenRTPServer 实现 MediaServer。
func (z ZLMMediaServer) OpenRTPServer(ctx context.Context, streamID string, ssrc uint32, mode PlayMode) (int, error) {
	tcpMode, err := mode.zlmTCPMode()
	if err != nil {
		return 0, err
	}
	return z.Client.OpenRTPServer(ctx, OpenRTPServerRequest{StreamID: streamID, SSRC: ssrc, TCPMode: tcpMode})
}

// UpdateSSRC 实现 MediaServer。
func (z ZLMMediaServer) UpdateSSRC(ctx context.Context, streamID string, ssrc uint32) error {
	return z.Client.UpdateRTPServerSSRC(ctx, streamID, ssrc)
}

// ConnectRTPServer 实现 MediaServer。
func (z ZLMMediaServer) ConnectRTPServer(ctx context.Context, streamID, host string, port int) error {
	return z.Client.ConnectRTPServer(ctx, streamID, host, port)
}

// CloseRTPServer 实现 MediaServer。
func (z ZLMMediaServer) CloseRTPServer(ctx context.Context, streamID string) error {
	_, err := z.Client.CloseRTPServer(ctx, streamID)
	return err
}

// ZLMSender 用 ZLMClient 实现 MediaSender：所有通道都转发同一路源流（App/Stream），
// 相当于一台只有一路视频源的摄像头。
type ZLMSender struct {
	Client *ZLMClient
	App    string
	Stream string
}

// Listen 实现 MediaSender。
func (z ZLMSender) Listen(ctx context.Context, _, ssrc string) (int, error) {
	return z.Client.StartSendRTPPassive(ctx, SendRTPRequest{App: z.App, Stream: z.Stream, SSRC: ssrc})
}

// Send 实现 MediaSender。
func (z ZLMSender) Send(ctx context.Context, _, ssrc, host string, port int, udp bool, srcPort int) error {
	_, err := z.Client.StartSendRTP(ctx, SendRTPRequest{
		App: z.App, Stream: z.Stream, SSRC: ssrc, DstHost: host, DstPort: port, UDP: udp, SrcPort: srcPort,
	})
	return err
}

// Stop 实现 MediaSender。对端（平台 ZLM）先关闭 TCP 媒体连接时，ZLM 会自动移除该发送器，
// 此时 stopSendRtp 返回 code=-1，视为已经停止（收发两端的拆除顺序天然存在竞态）。
func (z ZLMSender) Stop(ctx context.Context, _, ssrc string) error {
	err := z.Client.StopSendRTP(ctx, z.App, z.Stream, ssrc)
	if zerr, ok := errors.AsType[*ZLMError](err); ok && zerr.Code == ZLMCodeFailed {
		return nil
	}
	return err
}
