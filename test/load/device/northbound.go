package device

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// probe 记录一次完整的北向操作耗时。被测设备由本次操作创建，结束后软删除。
type probe struct {
	StartMS    int64 `json:"start_ms"`
	DurationMS int64 `json:"duration_ms"`
	Created    bool  `json:"created"`
	Disabled   bool  `json:"disabled"`
	Enabled    bool  `json:"enabled"`
	Deleted    bool  `json:"deleted"`
}

// probeDevice 只读取身份和状态，创建响应中的密钥不进入报告与错误。
type probeDevice struct {
	Name       string `json:"name"`
	Product    string `json:"product"`
	DeviceName string `json:"deviceName"`
	State      string `json:"state"`
}

func probeNorthbound(ctx context.Context, cfg Config, c *http.Client, clk clock.Clock) (out probe, err error) {
	started := clk.Now()
	out.StartMS = started.UnixMilli()
	defer func() { out.DurationMS = clk.Since(started).Milliseconds() }()
	base := strings.TrimRight(cfg.BaseURL, "/") + "/api/v1/"
	product := "products/" + cfg.ProductID
	deviceName := "load-probe-" + idgen.Compact(idgen.New())
	data := []byte(fmt.Sprintf(`{"product":%q,"deviceName":%q}`, product, deviceName))
	var response struct {
		Device probeDevice `json:"device"`
	}
	if err := request(ctx, c, cfg.Token, http.MethodPost, base+"devices", data, &response); err != nil {
		return out, fmt.Errorf("建设备: %w", err)
	}
	d := response.Device
	id, valid := strings.CutPrefix(d.Name, "devices/")
	if !valid || uuid.Validate(id) != nil || d.Product != product || d.DeviceName != deviceName {
		return out, errors.New("返回的设备与探测身份不一致")
	}
	path := base + d.Name
	out.Created = true
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		defer cancel()
		if deleteErr := request(cleanup, c, cfg.Token, http.MethodDelete, path, nil, nil); deleteErr != nil {
			err = errors.Join(err, fmt.Errorf("删除探测设备: %w", deleteErr))
		} else {
			out.Deleted = true
		}
	}()
	for _, op := range []struct {
		action string
		state  string
		passed *bool
	}{
		{"disable", "STATE_DISABLED", &out.Disabled},
		{"enable", "STATE_INACTIVE", &out.Enabled},
	} {
		var updated probeDevice
		if err := request(ctx, c, cfg.Token, http.MethodPost, path+":"+op.action, []byte("{}"), &updated); err != nil {
			return out, fmt.Errorf("设备 %s: %w", op.action, err)
		}
		if updated.Name != d.Name || updated.State != op.state {
			return out, fmt.Errorf("设备 %s 后的状态与预期不符", op.action)
		}
		*op.passed = true
	}
	return out, nil
}

func request(ctx context.Context, c *http.Client, token, method, path string, body []byte, response any) error {
	req, err := http.NewRequestWithContext(ctx, method, path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("构造请求: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.Do(req)
	if err != nil {
		return fmt.Errorf("发送请求: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("网关返回 HTTP %d", res.StatusCode)
	}
	if response == nil {
		return nil
	}
	if err := json.UnmarshalRead(io.LimitReader(res.Body, 1<<20), response); err != nil {
		return errors.New("网关返回无法解析的设备信息")
	}
	return nil
}
