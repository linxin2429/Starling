// Package subscriptionclient 是隔离验收使用的应用客户端。HTTPS 逐次签名，WSS 仅在首帧提交单次票据。
package subscriptionclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/authn"
)

const (
	resourceID    = `[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}`
	groupPattern  = `ruleSubscriptions/` + resourceID + `/groups/` + resourceID
	responseLimit = 1 << 20
)

var (
	errEndpoint = errors.New("订阅接入点须为同一主机的可信 HTTPS 与 WSS 基地址")
	errRequest  = errors.New("应用请求格式不符合契约")
	errResponse = errors.New("订阅响应格式不符合契约")
	postPath    = regexp.MustCompile(`^(` + groupPattern + `:(issueTicket|pull|ack|nack|extend)|rules/` +
		resourceID + `:triggerWebhook)$`)
	groupPath  = regexp.MustCompile("^" + groupPattern + "$")
	reasonCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,95}$`)
)

// Failure 保留稳定错误码，避免把含签名、票据或回执的完整响应输出到验收日志。
type Failure struct {
	Code   int
	Reason string
}

func (e *Failure) Error() string {
	return fmt.Sprintf("订阅请求失败，状态 %d，原因 %s", e.Code, e.Reason)
}

// Client 只允许访问构造时指定的本地代理，不读取系统代理或跟随重定向。
type Client struct {
	api, ws string
	http    *http.Client
	signer  *authn.AKSKSigner
}

// New 创建共享可信根的签名客户端。域名、证书链和端口均须与接入地址一致。
func New(api, ws string, roots *x509.CertPool, signer *authn.AKSKSigner) (*Client, error) {
	a, w := host(api, "https"), host(ws, "wss")
	if a == "" || a != w || roots == nil || signer == nil {
		return nil, errEndpoint
	}
	transport := &http.Transport{
		TLSClientConfig:    &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		DisableCompression: true, MaxResponseHeaderBytes: 16 << 10,
	}
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{api: "https://" + a, ws: "wss://" + w, http: client, signer: signer}, nil
}

func host(base, scheme string) string {
	target, err := url.Parse(base)
	if err != nil || target.Hostname() == "" || target.User != nil || target.Scheme != scheme {
		return ""
	}
	if strings.TrimSuffix(base, "/") != scheme+"://"+target.Host {
		return ""
	}
	return target.Host
}

// Close 释放客户端使用的空闲连接。已升级连接由调用者分别关闭。
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Post 只接受固定动作，凭据和参数都不会写入 URL。每次签名只用于一次请求。
func (c *Client) Post(ctx context.Context, resource string, in, out proto.Message) error {
	if out == nil {
		return errRequest
	}
	req, err := c.signed(ctx, resource, in)
	if err != nil {
		return err
	}
	return c.submit(req, out)
}

// CheckWebhookNonce 只对本次验收创建的入站规则核对一次签名只能受理一次。不会保存签名或原始响应。
func (c *Client) CheckWebhookNonce(
	ctx context.Context, name string, in *rulev1.TriggerRuleWebhookRequest,
) (*rulev1.TriggerRuleWebhookResponse, error) {
	if in == nil {
		return nil, errRequest
	}
	req, err := c.signed(ctx, name+":triggerWebhook", in)
	if err != nil {
		return nil, err
	}
	duplicate := req.Clone(ctx)
	duplicate.Body, err = req.GetBody()
	if err != nil {
		return nil, fmt.Errorf("复核入站请求体: %w", err)
	}
	defer duplicate.Body.Close()
	first := &rulev1.TriggerRuleWebhookResponse{}
	if err := c.submit(req, first); err != nil {
		return nil, err
	}
	err = c.submit(duplicate, &rulev1.TriggerRuleWebhookResponse{})
	denied, ok := errors.AsType[*Failure](err)
	if !ok || denied.Code != http.StatusUnauthorized || denied.Reason != "NONCE_REPLAYED" {
		return nil, errors.Join(errors.New("重复的入站签名未按 NONCE_REPLAYED 拒绝"), err)
	}
	return first, nil
}

func (c *Client) signed(ctx context.Context, resource string, in proto.Message) (*http.Request, error) {
	if !postPath.MatchString(resource) || in == nil {
		return nil, errRequest
	}
	raw, err := protojson.Marshal(in)
	if err != nil {
		return nil, errRequest
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.api+"/api/v1/"+resource, bytes.NewReader(raw))
	if err != nil {
		return nil, errRequest
	}
	req.Header.Set("Content-Type", "application/json")
	if err := c.signer.Sign(req); err != nil {
		return nil, fmt.Errorf("签名应用请求: %w", err)
	}
	return req, nil
}

func (c *Client) submit(req *http.Request, out proto.Message) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("提交应用请求: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, responseLimit+1))
	if err := errors.Join(readErr, resp.Body.Close()); err != nil {
		return fmt.Errorf("读取应用响应: %w", err)
	}
	return response(resp.StatusCode, data, out)
}

func response(status int, data []byte, out proto.Message) error {
	if len(data) > responseLimit {
		return errResponse
	}
	if status/100 != 2 {
		var body struct {
			Reason string `json:"reason"`
		}
		if json.Unmarshal(data, &body) != nil || !reasonCode.MatchString(body.Reason) {
			return errResponse
		}
		return &Failure{Code: status, Reason: body.Reason}
	}
	if protojson.Unmarshal(data, out) != nil {
		return errResponse
	}
	return nil
}
