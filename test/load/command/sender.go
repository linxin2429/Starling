package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// assignment 仅通过标准输入传给一个短生命周期客户端，不写文件、日志、参数或环境变量。
type assignment struct {
	StartMS   int64
	Quick     bool
	Index     int
	AccessKey string
	Secret    []byte
	Devices   []string
}

func (assignment) String() string   { return "[REDACTED]" }
func (assignment) GoString() string { return "[REDACTED]" }

type sender struct {
	base   string
	client *egress.Client
	signer *authn.AKSKSigner
	clk    clock.Clock
}

func httpClient(clk clock.Clock, allow ...string) (*egress.Client, error) {
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Timeout = 35 * time.Second
	cfg.ResponseHeaderTimeout = 34 * time.Second
	cfg.MaxIdleConnsPerHost = 128
	cfg.Policy.AllowCIDRs = allow
	return egress.NewClient(cfg, egress.WithClock(clk))
}

// 只允许 Compose 内部的 apigw 服务。固定连接准备阶段解析的私网地址，出站组件在连接时再次检查。
func gatewayAddress(addresses []netip.Addr) (string, error) {
	if len(addresses) == 0 {
		return "", errors.New("没有压测网关地址")
	}
	for _, addr := range addresses {
		if !addr.Unmap().IsPrivate() {
			return "", errors.New("压测网关解析到了非私网地址")
		}
	}
	return addresses[0].Unmap().String(), nil
}

func worker(ctx context.Context, clk clock.Clock, input io.Reader, output io.Writer) error {
	var work assignment
	if err := json.UnmarshalRead(io.LimitReader(input, 64<<10), &work); err != nil {
		return errors.New("签名客户端输入无效")
	}
	defer clear(work.Secret)
	if work.Index < 0 || work.Index >= clients || len(work.Devices) != perClient || work.StartMS <= 0 {
		return errors.New("签名客户端分配无效")
	}
	for _, id := range work.Devices {
		if !canonicalID(id) {
			return errors.New("设备 ID 无效")
		}
	}
	signer, err := authn.NewAKSKSigner(work.AccessKey, work.Secret, clk)
	if err != nil {
		return err
	}
	addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", "apigw")
	if err != nil {
		return fmt.Errorf("解析压测网关: %w", err)
	}
	address, err := gatewayAddress(addresses)
	if err != nil {
		return err
	}
	client, err := httpClient(clk, address)
	if err != nil {
		return err
	}
	defer client.HTTPClient().CloseIdleConnections()
	c := sender{client: client, base: "http://" + net.JoinHostPort(address, "8080"), signer: signer, clk: clk}
	result := make(map[string][]outcome)
	for _, phase := range schedule(time.UnixMilli(work.StartMS), work.Quick) {
		result[phase.Name], err = c.stage(ctx, phase, work)
		if err != nil {
			return err
		}
	}
	return json.MarshalWrite(output, result)
}

// 每次下发以同一绝对起点计算时刻。执行器来不及发出时记作漏发，禁止压缩到下一个时间片补发。
func (c sender) stage(ctx context.Context, s stage, work assignment) ([]outcome, error) {
	var jobs errgroup.Group
	jobs.SetLimit(256)
	count := (s.count() + clients - 1 - work.Index) / clients
	out := make([]outcome, count)
	for i := range out {
		global := i*clients + work.Index
		planned := s.at(global)
		if err := waitUntil(ctx, c.clk, planned); err != nil {
			return nil, errors.Join(err, jobs.Wait())
		}
		if c.clk.Since(planned) > 100*time.Millisecond {
			out[i].Problem = "late"
			continue
		}
		if !jobs.TryGo(func() error {
			method := s.method(global)
			deviceID := work.Devices[i%len(work.Devices)]
			start := c.clk.Now()
			if start.Sub(planned) > 100*time.Millisecond {
				out[i].Problem = "late"
				return nil
			}
			reason := c.send(ctx, deviceID, method, global)
			out[i] = outcome{Method: method, ElapsedUS: c.clk.Since(start).Microseconds(), Problem: reason}
			return nil
		}) {
			out[i].Problem = "saturated"
		}
	}
	return out, jobs.Wait()
}

func payload(method string, i int) (string, proto.Message) {
	field := func(k string) *structpb.Struct {
		return &structpb.Struct{Fields: map[string]*structpb.Value{k: structpb.NewNumberValue(float64(i))}}
	}
	if method == "set" {
		return ":setProperties", &commandv1.SetDevicePropertiesRequest{Properties: field("v1")}
	}
	r := &commandv1.InvokeDeviceServiceRequest{ServiceId: method, Params: field("n")}
	if method == "count" {
		r.Timeout = durationpb.New(30 * time.Second)
		r.Params = &structpb.Struct{}
	}
	return ":invokeService", r
}

func (c sender) send(ctx context.Context, id, method string, i int) string {
	path, msg := payload(method, i)
	body, err := protojson.Marshal(msg)
	if err != nil {
		return "encode"
	}
	endpoint := c.base + "/api/v1/devices/" + id + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "request"
	}
	req.Header.Set("Content-Type", "application/json")
	if err := c.signer.Sign(req); err != nil {
		return "sign"
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return "transport"
	}
	data, readErr := io.ReadAll(resp.Body)
	if closeErr := resp.Body.Close(); readErr != nil || closeErr != nil {
		return "read"
	}
	return classify(resp.StatusCode, data, id, method, i)
}

// 只接受 command 写入记录后返回的超时。网关自身超时或连接中断不能算作符合预期。
func classify(status int, data []byte, id, method string, i int) string {
	if method == "count" {
		var body struct {
			Reason  string                  `json:"reason"`
			Details []httpx.ErrorInfoDetail `json:"details"`
		}
		if status != http.StatusGatewayTimeout || json.Unmarshal(data, &body) != nil || body.Reason != "TIMEOUT" {
			return "expected_timeout"
		}
		for _, d := range body.Details {
			if d.Domain == "command.iot" && d.Reason == "TIMEOUT" && commandName(d.Metadata["command"]) {
				return ""
			}
		}
		return "gateway_timeout"
	}
	if status/100 != 2 {
		return "http_" + strconv.Itoa(status)
	}
	var cmd commandv1.Command
	dec := protojson.UnmarshalOptions{DiscardUnknown: true}
	if dec.Unmarshal(data, &cmd) != nil || !commandName(cmd.GetName()) || cmd.GetDevice() != "devices/"+id {
		return "invalid_response"
	}
	return checkReply(&cmd, method, i)
}

func checkReply(cmd *commandv1.Command, method string, i int) string {
	want, typ := "thing.service."+method, commandv1.Command_TYPE_SERVICE_INVOKE
	if method == "set" {
		want, typ = "thing.property.set", commandv1.Command_TYPE_PROPERTY_SET
	}
	if cmd.GetType() != typ || cmd.GetMethod() != want {
		return "wrong_method"
	}
	if method == "echo" {
		value := cmd.GetOutput().GetStructValue().GetFields()["n"]
		number, ok := value.GetKind().(*structpb.Value_NumberValue)
		if cmd.GetMode() != commandv1.Command_MODE_SYNC || cmd.GetState() != commandv1.Command_STATE_SUCCEEDED ||
			cmd.GetReplyCode() != 200 || !ok || number.NumberValue != float64(i) {
			return "wrong_reply"
		}
	} else if cmd.GetMode() != commandv1.Command_MODE_ASYNC || cmd.GetState() < commandv1.Command_STATE_CREATED ||
		cmd.GetState() > commandv1.Command_STATE_SUCCEEDED {
		return "failed"
	}
	return ""
}

func commandName(name string) bool {
	raw, ok := strings.CutPrefix(name, "commands/")
	return ok && canonicalID(raw)
}

func canonicalID(raw string) bool {
	id, err := idgen.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}
