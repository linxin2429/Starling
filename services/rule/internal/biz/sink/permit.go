package sink

import "context"

// Ticket 只定位已在库内认领的工作，不接受客户端提供目标、用途或载荷。
type Ticket struct {
	Tenant, Group, WorkID, AttemptID, RequestID string
	Generation                                  int64
	Probe                                       bool
}

// Issuer 强复核已登记尝试并签发一次性材料，无幂等秘密响应。
type Issuer interface {
	Issue(context.Context, Ticket) (*Material, error)
}

// Pointer 是已校验来源与事件头的消息。业务身份和原始字节仍需核对 PG 意图。
type Pointer struct {
	Tenant, Group, Dispatch, Action, Target string
	Route, Revision, Replay, Sequence       int64
	Digest                                  [32]byte
}

// Acceptor 只在唯一接管与 inbox 同一事务提交后成功返回。
type Acceptor interface {
	Accept(context.Context, Pointer) error
}

// Allowed 限制首次试连与新写入。回退时允许继续查证历史事实，无配置时禁止新副作用。
func Allowed(external func(string) bool, tenant, purpose string) bool {
	return purpose == Query || external != nil && (purpose == Send || purpose == ProbeOnly) && external(tenant)
}
