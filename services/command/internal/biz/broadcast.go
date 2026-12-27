package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/topic"
)

// Broadcast 是广播的汇总记录。审计完成而 FinishedAt 为空表示无法确认结果。
type Broadcast struct {
	Key
	ProductID                                 uuid.UUID
	ProductKey, Path, Topic                   string
	QoS                                       int32
	ContentJSON, Creator                      string
	PayloadSize, Nodes, Responded, Recipients int64
	CreatedAt, FinishedAt, AuditedAt          time.Time
}

// Name 返回广播资源名。
func (b Broadcast) Name() string { return "broadcasts/" + b.ID.String() }

// BroadcastInput 是不含服务端输出字段的广播请求。
type BroadcastInput struct {
	Request
	ProductKey, Path string
	QoS              int32
	Payload          []byte
}

func broadcastActor(ctx context.Context) (actor, error) {
	a, err := caller(ctx)
	if err != nil {
		return actor{}, err
	}
	if a.DataScope != principal.ScopeAll {
		return actor{}, ErrDenied.WithMetadata("check", "data_scope")
	}
	return a, nil
}

func (u *UseCase) broadcastReplay(ctx context.Context, a actor, req Request) (Broadcast, bool, error) {
	existing, err := u.existing(ctx, a.tenant, req)
	if err != nil || existing.Resource == uuid.Nil {
		return Broadcast{}, false, err
	}
	b, err := u.Store.GetBroadcast(ctx, Key{TenantID: a.tenant, ID: existing.Resource})
	if err != nil {
		return Broadcast{}, true, ErrUnavailable.WithCause(err)
	}
	if b.AuditedAt.IsZero() {
		return Broadcast{}, true, ErrConflict.WithMetadata("broadcast", b.Name())
	}
	return b, true, nil
}

// CreateBroadcast 每个节点最多请求一次。创建提交与结果汇总之间的失败绝不能触发重发。
func (u *UseCase) CreateBroadcast(ctx context.Context, in BroadcastInput) (Broadcast, error) {
	a, err := broadcastActor(ctx)
	if err != nil {
		return Broadcast{}, err
	}
	if b, ok, e := u.broadcastReplay(ctx, a, in.Request); ok || e != nil {
		return b, e
	}
	if err := topic.ValidatePath(in.Path); err != nil {
		return Broadcast{}, errorx.InvalidField("path", "广播路径无效")
	}
	if len(in.Payload) > MaxPayload {
		return Broadcast{}, tooLarge(len(in.Payload))
	}
	p, err := u.Products.ByKey(ctx, a.tenant, in.ProductKey)
	if err != nil {
		return Broadcast{}, beforeWrite(err)
	}
	if p.TenantID != a.tenant || p.ProductKey != in.ProductKey {
		return Broadcast{}, ErrProductNotFound.WithMetadata("product_key", in.ProductKey)
	}
	if err = u.Queue.LimitBroadcast(ctx, p.Key); err != nil {
		return Broadcast{}, beforeWrite(err)
	}
	nodes, err := u.Sessions.Nodes(ctx)
	if err != nil {
		return Broadcast{}, ErrUnavailable.WithCause(err)
	}
	b := Broadcast{
		Key: Key{TenantID: a.tenant, ID: u.IDs.New()}, ProductID: p.ID, ProductKey: p.ProductKey,
		Path: in.Path, Topic: topic.BroadcastTopic(p.ProductKey, in.Path), QoS: in.QoS,
		PayloadSize: int64(len(in.Payload)), ContentJSON: RecordJSON(in.Payload),
		Nodes: int64(len(nodes)), Creator: a.creator(),
	}
	var valid bool
	b.CreatedAt, valid = idgen.Timestamp(b.ID)
	if !valid {
		return Broadcast{}, ErrUnavailable
	}
	if err = u.Store.CreateBroadcast(ctx, b, in.Request); err != nil {
		return u.broadcastCreateError(ctx, a, in.Request, err)
	}
	return u.publishBroadcast(ctx, b, nodes, in.Payload)
}

func (u *UseCase) broadcastCreateError(ctx context.Context, a actor, req Request, err error) (Broadcast, error) {
	if !errors.Is(err, ErrDuplicate) {
		return Broadcast{}, err
	}
	if prev, ok, e := u.broadcastReplay(ctx, a, req); ok || e != nil {
		return prev, e
	}
	return Broadcast{}, ErrConflict
}

func (u *UseCase) publishBroadcast(ctx context.Context, b Broadcast, nodes []string,
	payload []byte,
) (Broadcast, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lease)
	defer cancel()
	b.Responded, b.Recipients = u.Outbound.Broadcast(ctx, nodes, b, payload)
	b.FinishedAt = u.Clock.Now()
	current, err := u.Store.FinishBroadcast(ctx, b)
	if err != nil {
		return Broadcast{}, ErrTimeout.WithMetadata("broadcast", b.Name()).WithCause(err)
	}
	if b.Responded == b.Nodes {
		u.Metrics.Broadcast("complete")
	} else {
		u.Metrics.Broadcast("partial")
	}
	return current, nil
}

// GetBroadcast 在全部数据范围内读取本租户的广播。
func (u *UseCase) GetBroadcast(ctx context.Context, id uuid.UUID) (Broadcast, error) {
	a, err := broadcastActor(ctx)
	if err != nil {
		return Broadcast{}, err
	}
	b, err := u.Store.GetBroadcast(ctx, Key{TenantID: a.tenant, ID: id})
	if err == nil && (b.TenantID != a.tenant || b.CreatedAt.Before(u.Clock.Now().Add(-u.opts.Retention))) {
		return Broadcast{}, ErrBroadcastNotFound.WithMetadata("broadcast", "broadcasts/"+id.String())
	}
	return b, err
}

// ListBroadcasts 将产品键换为 ID 以使用租户、产品、时间索引。
func (u *UseCase) ListBroadcasts(ctx context.Context, q Query) ([]Broadcast, Query, error) {
	a, err := broadcastActor(ctx)
	if err != nil {
		return nil, q, err
	}
	q.TenantID = a.tenant
	if q.ProductKey != "" {
		p, e := u.Products.ByKey(ctx, a.tenant, q.ProductKey)
		if errors.Is(e, ErrProductNotFound) {
			return nil, q, nil
		}
		if e != nil {
			return nil, q, e
		}
		if p.TenantID != a.tenant || p.ProductKey != q.ProductKey {
			return nil, q, nil
		}
		q.ProductID = p.ID
	}
	if err := q.bounds(u.Clock.Now(), u.opts.Retention, false); err != nil {
		return nil, q, err
	}
	rows, err := u.Store.ListBroadcasts(ctx, q)
	return rows, q, err
}
