// Package subscription 在 eval 上实现托管订阅的 gRPC 方法和供服务端应用使用的独立 WS 入口。
package subscription

import (
	"context"
	"crypto/sha256"
	"uuid"

	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

const collection = "ruleSubscriptions"

// Service 限定传输契约和调用方身份，领取和回执状态机由 HTTP 与 WS 共享。
type Service struct {
	v1.UnimplementedSubscriptionServiceServer
	Domain *biz.Service
	Pager  *pagination.Pager
	Clock  clock.Clock
}

func valid(s string, version byte) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == s && id[6]>>4 == version && id[8]>>6 == 2
}

func identity(ctx context.Context) (biz.Actor, error) {
	p, ok := principal.From(ctx)
	if !ok || p.PlatformAdmin || p.HomeTenantID != "" ||
		(p.Type != principal.TypeUser && p.Type != principal.TypeApp) ||
		p.DataScope == principal.ScopeUnspecified || !valid(p.ID, 7) || !valid(p.TenantID, 7) {
		return biz.Actor{}, biz.ErrDenied
	}
	a := biz.Actor{Tenant: p.TenantID, ID: p.ID, Restricted: p.DataScope != principal.ScopeAll}
	if p.Type == principal.TypeApp {
		if a.Restricted || p.IssuedBy != "apigw" || !valid(p.AccessKeyRef, 7) || p.AppRevision <= 0 {
			return biz.Actor{}, biz.ErrDenied
		}
		a.App, a.KeyRef, a.AppRevision = true, p.AccessKeyRef, p.AppRevision
	}
	return a, nil
}

func subID(name string) (string, error) {
	id, err := aip.ParseName(name, collection, biz.ErrNotFound)
	if err != nil || id.Version() != 7 || name != collection+"/"+id.String() {
		return "", biz.ErrNotFound
	}
	return id.String(), nil
}

func groupKey(name string) (biz.Key, error) {
	parent, group, err := aip.ParseChildName(name, collection, "groups", biz.ErrNotFound)
	if err != nil || parent.Version() != 7 || !valid(group, 7) || name != groupName(parent.String(), group) {
		return biz.Key{}, biz.ErrNotFound
	}
	return biz.Key{Subscription: parent.String(), Group: group}, nil
}

func groupName(sub, group string) string { return collection + "/" + sub + "/groups/" + group }

func command(ctx context.Context, method, name string, group bool) (biz.Command, error) {
	a, err := identity(ctx)
	if err != nil {
		return biz.Command{}, err
	}
	var k biz.Key
	switch {
	case group:
		k, err = groupKey(name)
	case method != "create_subscription" && method != "subscriptions":
		k.Subscription, err = subID(name)
	}
	if err != nil {
		return biz.Command{}, err
	}
	k.Tenant = a.Tenant
	return biz.Command{Query: biz.Query{Key: k, Method: method}, Actor: a}, nil
}

func revision(ctx context.Context, etag string) (int64, error) {
	n, err := aip.ExpectedRevision(ctx, etag)
	if err != nil || n < 1 {
		return 0, biz.ErrConflict
	}
	return n, nil
}

type (
	identified interface{ GetRequestId() string }
	reasoned   interface{ GetReason() string }
)

func change(ctx context.Context, method, name, etag string, group bool, req proto.Message) (biz.Command, error) {
	c, err := command(ctx, method, name, group)
	if err != nil {
		return biz.Command{}, err
	}
	if method != "create_subscription" && method != "create_group" {
		c.Revision, err = revision(ctx, etag)
		if err != nil {
			return biz.Command{}, err
		}
	}
	if r, ok := req.(reasoned); ok {
		c.Reason = r.GetReason()
	}
	if r, ok := req.(identified); ok {
		c.RequestID = r.GetRequestId()
	}
	if c.RequestID != "" {
		if !valid(c.RequestID, 4) {
			return biz.Command{}, biz.ErrInvalid
		}
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
		if err != nil {
			return biz.Command{}, biz.ErrInvalid.WithCause(err)
		}
		c.Fingerprint = sha256.Sum256(wire)
	}
	return c, nil
}

func fingerprint(c *biz.Command, req proto.Message) error {
	if c.RequestID == "" {
		return nil
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		return biz.ErrInvalid.WithCause(err)
	}
	c.Fingerprint = sha256.Sum256(wire)
	return nil
}

func checksum(input []byte) (biz.Hash, error) {
	if len(input) != 32 {
		return biz.Hash{}, biz.ErrInvalid
	}
	return biz.Hash(input), nil
}
