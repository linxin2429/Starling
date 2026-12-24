package scriptclient

import (
	"context"
	"errors"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// asService 清除上下文和显式出站元数据中的上游令牌。grpcx 会追加服务令牌，
// 如果保留旧元数据，服务端取到的第一个令牌仍可能属于上游用户。
func asService(ctx context.Context) context.Context {
	if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get(grpcx.HeaderPrincipal)) != 0 {
		md.Delete(grpcx.HeaderPrincipal)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	return principal.WithToken(ctx, "")
}

// Decode 解码透传上行报文，按输入顺序返回结果。出错时保留已完成的批次。
func (c *Client) Decode(ctx context.Context, ref ScriptRef, in []Input) ([]Output, error) {
	return c.run(ctx, ref, in, decode)
}

// Encode 将标准 JSON 报文编码为透传字节，按输入顺序返回结果。
func (c *Client) Encode(ctx context.Context, ref ScriptRef, in []Input) ([]Output, error) {
	return c.run(ctx, ref, in, encode)
}

// Transform 转换自定义 Topic 上行报文，按输入顺序返回结果。每条输入须带 Topic。
func (c *Client) Transform(ctx context.Context, ref ScriptRef, in []Input) ([]Output, error) {
	return c.run(ctx, ref, in, transform)
}

type method uint8

const (
	decode method = iota
	encode
	transform
)

const (
	maxItems = 16
	maxBytes = 7 << 19 // 3.5 MiB，留出 protobuf 编码、关联 ID 和 Topic 的开销。
)

func (c *Client) run(ctx context.Context, ref ScriptRef, in []Input, method method) ([]Output, error) {
	p := c.pools[c.Pool(ref.TenantID)]
	out := make([]Output, len(in))
	for start := 0; start < len(in); {
		n, r := c.batch(ctx, p, ref, method, in[start:], out[start:])
		if r.err != nil || r.reason != "" {
			// 只有明确属于整个脚本版本的失败才映射为所有剩余条目的设备码。
			for i := start; i < len(in); i++ {
				out[i] = Output{ID: in[i].ID, DeviceCode: r.code, Reason: r.reason, Err: r.err}
			}
			return out, r.err
		}
		start += n
	}
	return out, nil
}

func (c *Client) batch(ctx context.Context, p *pool, ref ScriptRef, method method,
	in []Input, out []Output,
) (int, result) {
	if err := ctx.Err(); err != nil {
		return 0, rejection(p.name, unsent(err))
	}
	if ref.TenantID == uuid.Nil || ref.ProductID == uuid.Nil || ref.Version < 1 {
		return 0, rejection(p.name, ErrInvalidArgument)
	}
	if c.scripts.blocked(ref) {
		return 0, result{code: 6801, reason: clientOpen}
	}
	if !c.PoolAvailable(p.name) {
		return 0, rejection(p.name, ErrPoolUnavailable)
	}
	until := c.quota.clock.Now().Add(c.quota.wait)
	release, err := c.quota.acquire(ctx, ref.TenantID, p.slots, until)
	if err != nil {
		return 0, rejection(p.name, err)
	}
	defer release()

	a := c.scripts.begin(ref, false)
	if a.isolated {
		if err := c.quota.take(ctx, c.scripts.serial, until, ErrNotSent); err != nil {
			return 0, rejection(p.name, err)
		}
		defer func() { <-c.scripts.serial }()
		a = c.scripts.begin(ref, true)
	}
	if a.state == nil {
		return 0, result{code: 6801, reason: clientOpen}
	}
	if a.isolated {
		in = in[:1]
	}
	n := batchSize(in)
	r := c.invoke(ctx, p, ref, method, in[:n], out[:n])
	c.scripts.finish(ctx, p.name, ref, a, r.outcome)
	return n, r
}

func batchSize(in []Input) int {
	total := 0
	for i, item := range in {
		if i == maxItems || len(item.Data) > maxBytes-total {
			return i
		}
		total += len(item.Data)
	}
	return len(in)
}

var inputID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func valid(in []Input, method method) bool {
	if len(in) == 0 {
		return false
	}
	ids := make(map[string]struct{}, len(in))
	for _, item := range in {
		if len(item.Data) > 256<<10 || !inputID.MatchString(item.ID) ||
			len(item.Topic) > 256 || !utf8.ValidString(item.Topic) || (method == transform && item.Topic == "") {
			return false
		}
		if _, ok := ids[item.ID]; ok {
			return false
		}
		ids[item.ID] = struct{}{}
	}
	return true
}

func (c *Client) invoke(ctx context.Context, p *pool, ref ScriptRef, op method, in []Input, out []Output) result {
	if !valid(in, op) {
		return rejection(p.name, ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return rejection(p.name, unsent(err))
	}
	if deadline, ok := ctx.Deadline(); ok && !fits(time.Until(deadline), len(in)) {
		return rejection(p.name, ErrNotSent)
	}
	done, err := p.breaker.allow()
	if err != nil || c.closed.Load() {
		return rejection(p.name, ErrPoolUnavailable)
	}
	ctx, cancel := context.WithTimeout(asService(ctx), callTimeout)
	defer cancel()
	events := &progress{}
	resp, err := op.call(context.WithValue(ctx, progressKey{}, events), p.rpc, ref, in)
	var r result
	switch {
	case c.closed.Load() && err != nil:
		r = rejection(p.name, ErrPoolUnavailable)
	case err != nil:
		r = classify(ctx, events, p.name, err, false)
	case !copyOutputs(out, in, resp):
		r = fault(p.name, errors.New("scriptclient: 脚本结果数量、关联标识或状态不符合契约"))
	}
	r.report(done)
	return r
}

// fits 使用本次 RPC 实际可用时长的 75% 为批预算，执行至少需要每条 50 ms 外加 150 ms。
func fits(left time.Duration, size int) bool {
	return min(left, callTimeout)*3/4 >= time.Duration(size)*50*time.Millisecond+150*time.Millisecond
}

func (op method) call(ctx context.Context, rpc scriptv1.InternalServiceClient,
	ref ScriptRef, in []Input,
) ([]*scriptv1.ScriptOutput, error) {
	script := &scriptv1.ScriptRef{
		TenantId: ref.TenantID.String(), ProductId: ref.ProductID.String(), Version: ref.Version,
	}
	inputs := make([]*scriptv1.ScriptInput, len(in))
	for i, item := range in {
		inputs[i] = item.proto()
	}
	switch op {
	case decode:
		out, err := rpc.DecodeRaw(ctx, &scriptv1.DecodeRawRequest{Script: script, Inputs: inputs})
		return out.GetOutputs(), err
	case encode:
		out, err := rpc.EncodeRaw(ctx, &scriptv1.EncodeRawRequest{Script: script, Inputs: inputs})
		return out.GetOutputs(), err
	case transform:
		out, err := rpc.TransformPayload(ctx, &scriptv1.TransformPayloadRequest{Script: script, Inputs: inputs})
		return out.GetOutputs(), err
	default:
		return nil, ErrInvalidArgument
	}
}

func (in Input) proto() *scriptv1.ScriptInput {
	return &scriptv1.ScriptInput{Id: in.ID, Data: in.Data, Topic: in.Topic}
}

func copyOutputs(out []Output, in []Input, resp []*scriptv1.ScriptOutput) bool {
	if len(in) != len(resp) {
		return false
	}
	for i, item := range resp {
		if item.GetId() != in[i].ID {
			return false
		}
		output := convert(item)
		output.DeviceCode = DeviceCode(output.Status)
		switch output.Status {
		case scriptv1.ScriptOutput_STATUS_OK:
		case scriptv1.ScriptOutput_STATUS_EXCEPTION:
			output.Reason = "exception"
		case scriptv1.ScriptOutput_STATUS_TIMEOUT:
			output.Reason = "timeout"
		case scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID:
			output.Reason = "output_invalid"
		case scriptv1.ScriptOutput_STATUS_OUTPUT_TOO_LARGE:
			output.Reason = "output_too_large"
		default:
			return false
		}
		out[i] = output
	}
	return true
}

func convert(item *scriptv1.ScriptOutput) Output {
	return Output{
		ID: item.GetId(), Data: item.GetData(),
		Status: item.GetStatus(), ErrorMessage: item.GetErrorMessage(),
	}
}

// RunDraft 以租户所在的脚本池运行一条草稿输入，不占用批量调用的名额。
// 返回逐条状态及草稿已定义的全部入口，不映射设备码。租户过载与字段错误原样交给 product。
func (c *Client) RunDraft(ctx context.Context, tenantID, productID uuid.UUID, source string,
	fn scriptv1.RunDraftScriptRequest_Function, in Input,
) (DraftResult, error) {
	name := c.Pool(tenantID)
	p := c.pools[name]
	if err := ctx.Err(); err != nil {
		return DraftResult{}, rejection(name, unsent(err)).err
	}
	done, err := p.breaker.allow()
	if err != nil || c.closed.Load() {
		return DraftResult{}, rejection(name, ErrPoolUnavailable).err
	}
	ctx, cancel := context.WithTimeout(asService(ctx), draftTimeout)
	defer cancel()
	events := &progress{}
	resp, err := p.rpc.RunDraftScript(context.WithValue(ctx, progressKey{}, events), &scriptv1.RunDraftScriptRequest{
		TenantId: tenantID.String(), ProductId: productID.String(), Source: source,
		ScriptFunction: fn, Input: in.proto(),
	})
	var r result
	switch {
	case c.closed.Load() && err != nil:
		r = rejection(p.name, ErrPoolUnavailable)
	case err != nil:
		r = classify(ctx, events, p.name, err, true)
	case resp.GetOutput() == nil || resp.GetOutput().GetId() != in.ID:
		r = fault(name, errors.New("scriptclient: 草稿结果缺失或关联标识不匹配"))
	}
	r.report(done)
	if r.err != nil {
		return DraftResult{}, r.err
	}
	return DraftResult{
		Output: convert(resp.GetOutput()), Duration: resp.GetDuration().AsDuration(),
		ImplementedFunctions: resp.GetImplementedFunctions(),
	}, nil
}
