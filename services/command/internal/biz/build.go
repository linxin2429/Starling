package biz

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
)

const (
	setMethod     = "thing.property.set"
	serviceMethod = "thing.service." // 后接服务标识符。
)

// Input 表示四个下发接口的输入。时间零值表示未指定。
type Input struct {
	Request
	DeviceID        uuid.UUID
	Kind            Kind
	Properties      map[string]jsontext.Value
	PropertyIDs     []string
	ServiceID, Path string
	Params          jsontext.Value
	Payload         []byte
	QoS             *int32
	TTL, Timeout    time.Duration
}

type plan struct {
	product Product
	mode    Mode
	method  string
	topic   topic.Kind
	params  jsontext.Value
	ids     []string
}

func (u *UseCase) prepare(ctx context.Context, a actor, in Input) (plan, Device, error) {
	d, err := u.Devices.Resolve(ctx, a.Principal, Key{TenantID: a.tenant, ID: in.DeviceID})
	if err != nil {
		return plan{}, Device{}, beforeWrite(err)
	}
	p, err := u.Products.Product(ctx, Key{TenantID: a.tenant, ID: d.ProductID})
	if err != nil {
		return plan{}, Device{}, beforeWrite(err)
	}
	if p.TenantID != a.tenant || p.ID != d.ProductID || p.ProductKey == "" {
		return plan{}, Device{}, ErrProductNotFound.WithMetadata("product", "products/"+d.ProductID.String())
	}
	result, err := u.validate(ctx, in, p)
	if recheck(err) {
		newer, changed, checkErr := u.Products.Recheck(ctx, p)
		if checkErr != nil {
			return plan{}, Device{}, beforeWrite(checkErr)
		}
		if changed && newer.Key == p.Key && newer.ProductKey == p.ProductKey {
			result, err = u.validate(ctx, in, newer)
		}
	}
	if e, ok := errors.AsType[*tsl.ValueError](err); ok {
		return plan{}, Device{}, ErrParameter.WithMetadata(
			"identifier", e.Identifier, "code", strconv.Itoa(int(e.Code)))
	}
	return result, d, err
}

func recheck(err error) bool {
	if e, ok := errors.AsType[*tsl.ValueError](err); ok {
		return e.Code == alink.CodePropertyNotFound || e.Code == alink.CodeServiceNotFound
	}
	return errors.Is(err, ErrModelMissing) || errors.Is(err, ErrScript)
}

func (u *UseCase) validate(ctx context.Context, in Input, p Product) (plan, error) {
	dst := plan{product: p, mode: Async}
	if in.Kind == Custom {
		if err := topic.ValidatePath(in.Path); err != nil {
			return plan{}, errorx.InvalidField("path", "自定义路径无效")
		}
		for _, filter := range p.Subscriptions {
			if topic.MatchFilter(filter, in.Path) {
				return dst, nil
			}
		}
		return plan{}, ErrTopic.WithMetadata("path", in.Path)
	}
	if p.ModelVersion == 0 {
		return plan{}, ErrModelMissing.WithMetadata("product", "products/"+p.ID.String())
	}
	if p.Raw && p.ScriptVersion == 0 {
		return plan{}, ErrScript.WithMetadata("code", "6800")
	}
	v, err := u.Products.Validator(ctx, p)
	if err != nil {
		return plan{}, beforeWrite(err)
	}
	if p.BoolAsInt {
		v = v.BoolAsInt()
	}
	if err := dst.normalize(in, v); err != nil {
		return plan{}, err
	}
	if dst.mode == Sync && in.TTL != 0 {
		return plan{}, errorx.InvalidField("ttl", "同步调用请使用 timeout")
	}
	if dst.mode == Async && in.Timeout != 0 {
		return plan{}, errorx.InvalidField("timeout", "异步调用请使用 ttl")
	}
	return dst, nil
}

func (p *plan) normalize(in Input, v *tsl.Validator) error {
	var err error
	switch in.Kind {
	case Set:
		p.topic, p.method = topic.KindPropertySet, setMethod
		p.ids = slices.Sorted(maps.Keys(in.Properties))
		props := make(map[string]jsontext.Value, len(p.ids))
		for _, id := range p.ids {
			val, e := v.WritableProperty(id, in.Properties[id])
			if e != nil {
				return e
			}
			props[id] = val.AppendJSON(nil)
		}
		p.params, err = json.Marshal(props, json.Deterministic(true))
	case Fetch:
		p.topic, p.method, p.mode = topic.KindPropertyGet, "thing.property.get", Sync
		p.ids = in.PropertyIDs
		for _, id := range p.ids {
			if !v.HasProperty(id) {
				return &tsl.ValueError{Code: alink.CodePropertyNotFound, Identifier: id}
			}
		}
		p.params, err = json.Marshal(in.PropertyIDs)
	case Invoke:
		p.topic, p.method = topic.KindService, serviceMethod+in.ServiceID
		if len(p.method) > alink.MaxMethodBytes {
			return errorx.InvalidField("service_id", "服务方法名过长")
		}
		var call tsl.CallType
		call, p.params, err = v.ServiceInputs(in.ServiceID, in.Params)
		if call == tsl.CallSync {
			p.mode = Sync
		}
	default:
		return errorx.InvalidField("type", "指令类型无效")
	}
	return err
}

func (u *UseCase) build(ctx context.Context, a actor, d Device, p plan, in Input) (Command, error) {
	c := Command{
		Ref:       Ref{TenantID: a.tenant, ID: u.IDs.New(), DeviceID: in.DeviceID},
		ProductID: d.ProductID, ProductKey: p.product.ProductKey, DeviceName: d.Name,
		Type: in.Kind, Mode: p.mode, State: Created, Revision: 1, Creator: a.creator(),
		Method: p.method, PropertyIDs: p.ids, QoS: 1,
	}
	var valid bool
	c.CreatedAt, valid = idgen.Timestamp(c.ID)
	if !valid {
		return Command{}, ErrUnavailable
	}
	c.UpdatedAt = c.CreatedAt
	c.Deadline = c.CreatedAt.Add(cmp.Or(in.TTL, u.opts.DefaultTTL))
	if p.mode == Sync {
		c.Deadline = c.CreatedAt.Add(cmp.Or(in.Timeout, u.opts.DefaultTimeout))
	}
	if p.product.Numeric && in.Kind != Custom {
		n, err := u.Queue.NumericID(ctx, c.device())
		if err != nil {
			return Command{}, ErrUnavailable.WithCause(err)
		}
		c.NumericID = n
	}
	if err := c.encode(p, in); err != nil {
		return Command{}, err
	}
	if len(c.Topic) > 256 {
		return Command{}, errorx.InvalidField("path", "Topic 过长")
	}
	if len(c.Payload) > MaxPayload {
		return Command{}, tooLarge(len(c.Payload))
	}
	return c, nil
}

func (c *Command) encode(p plan, in Input) error {
	if in.Kind == Custom {
		if in.QoS != nil {
			c.QoS = *in.QoS
		}
		c.Topic = topic.UserTopic(c.ProductKey, c.DeviceName, in.Path)
		c.Payload, c.ParamsJSON = in.Payload, RecordJSON(in.Payload)
		return nil
	}
	req := alink.Request{
		ID: c.MessageID(), Timestamp: alink.NewTimestamp(c.CreatedAt), Method: c.Method, Params: p.params,
	}
	payload, err := alink.EncodeRequest(req)
	if err != nil {
		return errorx.InvalidField("params", "报文编码失败").WithCause(err)
	}
	c.Payload, c.ParamsJSON = payload, RecordJSON(p.params)
	if p.product.Raw {
		c.Type, p.topic, c.ParamsJSON = Raw, topic.KindDownRaw, RecordJSON(payload)
	}
	c.Topic = topic.Build(p.topic, c.ProductKey, c.DeviceName, in.ServiceID)
	return nil
}
