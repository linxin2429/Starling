package p3check

import (
	"crypto/sha256"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// WaitScope 只允许本轮创建的租户、策略发布修订、产品和设备。
type WaitScope struct {
	Tenant, Policy, Product, Device string
	Binding, Version                string
	Revision                        int64
}

// WaitProof 是由 rule_wait 和当前托管发布的只读联查得到的确切到期身份。
type WaitProof struct {
	WaitScope
	Rule, Key, Fire string
	Generation      int64
	At              time.Time
	PayloadDigest   [sha256.Size]byte
}

var errUnproven = errors.New("本轮等待登记与首发到期消息不符")

// Duplicates 根据本轮授权对象和已登记身份构造两个传输副本。任何不一致均不产生副本。
// 不转发抓取连接的应答地址。调用方仍须在本次专用隔离环境显式启用投递。
func (p WaitProof) Duplicates(scope WaitScope, m *nats.Msg) ([2]*nats.Msg, error) {
	var out [2]*nats.Msg
	if !p.matches(scope) || m == nil || m.Subject != mq.TimerSubject("rule", "wait") {
		return out, errUnproven
	}
	if !p.headers(m.Header) || !p.body(m.Data) {
		return out, errUnproven
	}
	original := &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data}
	for i := range out {
		duplicate, err := mq.ReplayMessage(original, int64(i+1))
		if err != nil {
			return [2]*nats.Msg{}, err
		}
		out[i] = duplicate
	}
	return out, nil
}

func (p WaitProof) matches(scope WaitScope) bool {
	if p.WaitScope != scope || scope.Revision <= 0 || p.Generation <= 0 || p.At.IsZero() {
		return false
	}
	ids := []string{p.Tenant, p.Policy, p.Product, p.Device, p.Binding, p.Version, p.Rule, p.Key, p.Fire}
	for _, value := range ids {
		id, err := idgen.Parse(value)
		if err != nil || id.Version() != 7 || id.String() != value {
			return false
		}
	}
	return true
}

func (p WaitProof) headers(h nats.Header) bool {
	required := map[string]string{
		mq.HeaderSpecVersion: mq.SpecVersion, mq.HeaderSource: mq.SourceOf("scheduler"),
		mq.HeaderID: p.Fire, mq.HeaderMsgID: p.Fire, mq.HeaderType: mq.CETypeTimerFired,
		mq.HeaderTenant: p.Tenant, mq.HeaderTime: p.At.UTC().Format(mq.TimeLayout),
		mq.HeaderContentType: mq.ContentTypeProto,
	}
	for k, v := range h {
		if len(v) != 1 {
			return false
		}
		if k == mq.HeaderTraceparent || k == mq.HeaderTracestate {
			continue
		}
		if want, ok := required[k]; !ok || want != v[0] {
			return false
		}
		delete(required, k)
	}
	return len(required) == 0
}

func (p WaitProof) body(data []byte) bool {
	var f eventv1.TimerFired
	if len(data) > 8<<10 || proto.Unmarshal(data, &f) != nil || len(f.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	return p.identity(&f) && f.GetFireTime().IsValid() && f.GetFireTime().AsTime().Equal(p.At) &&
		f.GetScheduleTime().IsValid() &&
		len(f.GetPayload()) <= 4096 && sha256.Sum256(f.GetPayload()) == p.PayloadDigest
}

func (p WaitProof) identity(f *eventv1.TimerFired) bool {
	return f.GetOwner() == "rule" && f.GetKind() == "wait" && f.GetKey() == p.Key &&
		f.GetTenantId() == p.Tenant && f.GetFireId() == p.Fire && f.GetVersion() == p.Generation &&
		f.GetCronRevision() == 0 && f.GetOccurrenceId() == "" && f.GetOccurrenceSeq() == 0
}
