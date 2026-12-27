// Package data 在隔离的模拟器负载下核对时序服务的结构变更、查询时延与租户隔离。
package data

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/tdx"
)

type endpoint struct {
	base   string
	client *http.Client
}

func local(key string, fallback int) (endpoint, error) {
	port := fallback
	if v := os.Getenv(key); v != "" {
		p, err := strconv.ParseUint(v, 10, 16)
		if err != nil || p == 0 {
			return endpoint{}, fmt.Errorf("无效的本机端口 %s", key)
		}
		port = int(p)
	}
	return endpoint{
		base: fmt.Sprintf("http://127.0.0.1:%d", port),
		client: &http.Client{
			Transport: &http.Transport{MaxIdleConnsPerHost: 64}, Timeout: 8 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

type responseError struct {
	status int
	Reason string `json:"reason"`
}

func (e *responseError) Error() string { return fmt.Sprintf("HTTP %d (%s)", e.status, e.Reason) }

func (e endpoint) do(req *http.Request) ([]byte, error) {
	res, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求本机服务: %w", err)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err := errors.Join(err, res.Body.Close()); err != nil {
		return nil, err
	}
	if res.StatusCode/100 != 2 {
		failure := &responseError{status: res.StatusCode}
		if json.Unmarshal(body, failure) != nil {
			failure.Reason = "INVALID_RESPONSE"
		}
		return nil, failure
	}
	return body, nil
}

func (e endpoint) call(ctx context.Context, token, method, path string, in, out proto.Message,
) error {
	var body io.Reader = http.NoBody
	if in != nil {
		raw, err := protojson.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.base+"/api/v1/"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	data, err := e.do(req)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, out); err != nil {
		return fmt.Errorf("解析网关响应: %w", err)
	}
	return nil
}

func (e endpoint) compute(ctx context.Context, clk clock.Clock, token, method, path string, in, out proto.Message,
) error {
	// product 在事务前拒绝超过发布频率的请求，只有此种拒绝允许重试。
	for {
		err := e.call(ctx, token, method, path, in, out)
		status, ok := errors.AsType[*responseError](err)
		if !ok || status.status != http.StatusTooManyRequests || status.Reason != errorx.ReasonRateLimited {
			return err
		}
		if err := waitUntil(ctx, clk, clk.Now().Add(time.Second)); err != nil {
			return err
		}
	}
}

func waitUntil(ctx context.Context, clk clock.Clock, at time.Time) error {
	d := clk.Until(at)
	if d <= 0 {
		return ctx.Err()
	}
	timer := clk.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C():
		return ctx.Err()
	}
}

type shape struct {
	Width int32
	Added bool
}

func (e endpoint) columns(ctx context.Context, database, stable, password string) (shape, error) {
	spec, ok := tdx.LookupDatabase(database)
	if !ok || spec.Tier == "" || tdx.ValidateIdent(stable) != nil ||
		!strings.HasPrefix(stable, "prop_") || password == "" {
		return shape{}, errors.New("时序设备库、超级表名或只读凭据无效")
	}
	// 库来自 TD-06 目录，表名只含通过 TDengine 标识符校验的产品 ID。
	sql := "SELECT col_name,col_length FROM information_schema.ins_columns WHERE db_name = '" + database +
		"' AND table_name = '" + stable + "' AND table_type='SUPER_TABLE'" +
		" AND col_name IN ('c_label','c_voltage') LIMIT 2"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.base+"/rest/sql", strings.NewReader(sql))
	if err != nil {
		return shape{}, err
	}
	req.SetBasicAuth(tdx.ReaderAccount, password)
	raw, err := e.do(req)
	if err != nil {
		return shape{}, err
	}
	return decodeShape(raw)
}

func decodeShape(raw []byte) (shape, error) {
	var res struct {
		Code *int    `json:"code"`
		Data [][]any `json:"data"`
	}
	if json.Unmarshal(raw, &res) != nil || res.Code == nil || *res.Code != 0 {
		return shape{}, errors.New("读取 TDengine 实际列信息失败")
	}
	var result shape
	for _, row := range res.Data {
		if len(row) != 2 {
			return shape{}, errors.New("列信息格式错误")
		}
		switch row[0] {
		case "c_label":
			width, ok := row[1].(float64)
			if !ok || width <= 2 || width > 65535 || float64(int(width)) != width {
				return shape{}, errors.New("字符串宽度无效")
			}
			// 3.4.3.9 的 ins_columns.col_length 含 VARCHAR 的两字节长度前缀。
			result.Width = int32(width) - 2
		case "c_voltage":
			result.Added = true
		default:
			return shape{}, errors.New("出现未请求的列")
		}
	}
	return result, nil
}

func utc(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func bounds(end time.Time, window time.Duration) url.Values {
	return url.Values{"startTime": {utc(end.Add(-window))}, "endTime": {utc(end)}}
}
