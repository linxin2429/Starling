// Package northbound 用独立租户签名调用平台北向 API。
package northbound

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/netsim"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Certificates 是本地证书保管接口。
type Certificates interface {
	SavePair(d *provision.Credential, cert, key []byte) error
}

// Client 复用出站连接，账号的限速和签名状态彼此独立。
type Client struct {
	base     string
	out      *egress.Client
	cert     Certificates
	clk      clock.Clock
	aliases  map[string]string
	accounts map[string]*account
}

type account struct {
	signer       *authn.AKSKSigner
	create, read *rate.Limiter
}

// New 建立无重定向的受限 HTTP 客户端；异步核对通过查询限速器单独控制带宽。
func New(c config.Northbound, clk clock.Clock, cert Certificates) (*Client, error) {
	u, err := url.Parse(c.URL)
	if err != nil || u.Hostname() == "" || u.User != nil {
		return nil, errors.New("无效的网关地址")
	}
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Policy = netsim.Policy(u.Hostname())
	cfg.MaxIdleConnsPerHost = 128
	cfg.ResponseHeaderTimeout = 34 * time.Second
	cfg.Timeout = 35 * time.Second
	out, err := egress.NewClient(cfg, egress.WithClock(clk))
	if err != nil {
		return nil, err
	}
	cl := &Client{
		base: strings.TrimRight(c.URL, "/") + "/api/v1/", out: out, cert: cert, clk: clk,
		aliases: map[string]string{}, accounts: map[string]*account{},
	}
	for alias, a := range c.Accounts {
		signer, e := authn.NewAKSKSigner(a.AccessKey, []byte(a.SecretKey), clk)
		if e != nil {
			return nil, fmt.Errorf("应用 %s 签名: %w", alias, e)
		}
		cl.aliases[alias] = a.TenantID
		// 为批量创建设备的每秒五次限额留出余量。
		cl.accounts[a.TenantID] = &account{
			signer: signer,
			create: rate.NewLimiter(rate.Every(210*time.Millisecond), 1), read: rate.NewLimiter(50, 5),
		}
	}
	return cl, nil
}

// Close 释放空闲连接。完成所有请求后调用。
func (c *Client) Close() { c.out.HTTPClient().CloseIdleConnections() }

type statusError struct {
	code    int
	mid     string
	timeout bool
}

func (e statusError) Error() string { return fmt.Sprintf("网关返回 HTTP %d", e.code) }

// call 不重试、不传幂等键。错误不回显响应体，尤其是包含一次性凭据的批量响应。
func (c *Client) call(ctx context.Context, tenant, method, path string, in, out proto.Message) error {
	a := c.accounts[tenant]
	if a == nil {
		return errors.New("没有对应租户的账号")
	}
	if method == http.MethodGet {
		if err := a.read.Wait(ctx); err != nil {
			return err
		}
	}
	var data []byte
	if in != nil {
		body, err := protojson.Marshal(in)
		if err != nil {
			return errors.New("请求编码失败")
		}
		data = body
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(data))
	if err != nil {
		return errors.New("请求地址不合法")
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if err := a.signer.Sign(req); err != nil {
		return fmt.Errorf("签名: %w", err)
	}
	resp, err := c.out.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("读取响应: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeStatus(resp.StatusCode, data)
	}
	dec := protojson.UnmarshalOptions{DiscardUnknown: true}
	if out != nil && dec.Unmarshal(data, out) != nil {
		return errors.New("网关响应格式错误")
	}
	return nil
}

func resource(name, collection string) (string, error) {
	id, ok := strings.CutPrefix(name, collection+"/")
	u, err := idgen.Parse(id)
	if !ok || err != nil || u.String() != id {
		return "", fmt.Errorf("非法的 %s 资源名", collection)
	}
	return id, nil
}
