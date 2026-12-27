package scriptclient

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc/stats"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

type outcome uint8

const (
	completed   outcome = iota // 正常应答或明确归属于该脚本的整批失败
	failed                     // 平台侧故障，计入按池熔断
	interrupted                // 请求发出但没有收到 trailer，只计入脚本版本隔离
	ignored                    // 未执行、取消、过载或不可重试的错误，不改动熔断计数
)

type result struct {
	outcome outcome
	err     error
	code    int32
	reason  string
}

// report 只将实际发生的平台故障交给池熔断器。排除的请求保留先前的连续失败次数。
func (r result) report(done func(error)) {
	switch r.outcome {
	case completed:
		done(nil)
	case failed:
		done(ErrPoolUnavailable)
	case interrupted, ignored:
		done(errUncounted)
	}
}

var errUncounted = errors.New("scriptclient: 不计入熔断")

type requestError struct {
	name     string
	category error
	cause    error
}

// Error 只展示池名和错误分类，原始错误通过 errors.As 与 errors.Is 访问。
func (e *requestError) Error() string {
	return fmt.Sprintf("%s（池 %s）", e.category, e.name)
}

func (e *requestError) Unwrap() []error {
	if e.cause == nil {
		return []error{e.category}
	}
	return []error{e.category, e.cause}
}

func rejection(name string, category error) result {
	if errors.Is(category, context.Canceled) {
		return result{outcome: ignored, err: category}
	}
	return result{outcome: ignored, err: &requestError{name: name, category: category}}
}

func fault(name string, cause error) result {
	return result{outcome: failed, err: &requestError{name: name, category: ErrPoolUnavailable, cause: cause}}
}

// classify 根据真实的收发进度识别中断。RST_STREAM 与连接断开可能映射到不同的 gRPC 状态码。
func classify(ctx context.Context, p *progress, name string, cause error, draft bool) result {
	if errors.Is(ctx.Err(), context.Canceled) {
		return rejection(name, ctx.Err())
	}
	if ctx.Err() == nil && p.sent.Load() && !p.trailer.Load() {
		r := fault(name, cause)
		r.outcome = interrupted
		return r
	}
	e := errorx.From(cause)
	if e.Domain() != "script.iot" {
		return fault(name, cause)
	}
	if draft {
		if e.Code() == errorx.CodeInvalidArgument || isBusy(e) {
			return result{outcome: ignored, err: cause}
		}
		return fault(name, cause)
	}
	return batchFailure(name, e)
}

func isBusy(e *errorx.Error) bool {
	return e.Reason() == scriptv1.ScriptErrorReason_SCRIPT_ERROR_REASON_SCRIPT_TENANT_BUSY.Reason()
}

func batchFailure(name string, e *errorx.Error) result {
	var category error
	switch {
	case e.Reason() == scriptv1.ScriptErrorReason_SCRIPT_ERROR_REASON_SCRIPT_NOT_FOUND.Reason():
		return result{code: 6800, reason: "not_found"}
	case e.Reason() == scriptv1.ScriptErrorReason_SCRIPT_ERROR_REASON_SCRIPT_COMPILE_FAILED.Reason():
		return result{code: 6801, reason: "compile_failed"}
	case e.Reason() == scriptv1.ScriptErrorReason_SCRIPT_ERROR_REASON_SCRIPT_CIRCUIT_OPEN.Reason():
		return result{code: 6801, reason: "circuit_open"}
	case isBusy(e):
		category = ErrTenantOverloaded
	case e.Code() == errorx.CodeInternal && e.Metadata()["cause"] == "source_mismatch":
		category = ErrScriptCorrupted
	case e.Code() == errorx.CodeInvalidArgument:
		category = ErrInvalidArgument
	default:
		return fault(name, e)
	}
	return result{outcome: ignored, err: &requestError{name: name, category: category, cause: e}}
}

// progress 的两个事件分别来自写入路径和传输层读循环。只跟踪本次调用，不记录载荷。
type progress struct {
	sent, trailer atomic.Bool
}

type progressKey struct{}

type rpcEvents struct{}

func (rpcEvents) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (rpcEvents) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (rpcEvents) HandleConn(context.Context, stats.ConnStats) {}

func (rpcEvents) HandleRPC(ctx context.Context, event stats.RPCStats) {
	p, ok := ctx.Value(progressKey{}).(*progress)
	if !ok {
		return
	}
	switch event.(type) {
	case *stats.Begin:
		// GOAWAY 或 REFUSED_STREAM 引发的透明重试尚未交由服务端处理，按新流重新观察。
		p.sent.Store(false)
		p.trailer.Store(false)
	case *stats.OutPayload:
		p.sent.Store(true)
	case *stats.InTrailer:
		p.trailer.Store(true)
	}
}
