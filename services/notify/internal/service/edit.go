package service

import (
	"context"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/service/dispatch"
)

type configuration interface {
	proto.Message
	GetName() string
	GetEtag() string
}

func writable(k biz.Kind) []string {
	fields := map[biz.Kind][]string{
		biz.Channel: {
			"endpoint", "rate_limit", "require_receipt", "verification",
			"verification_template", "test_template",
		},
		biz.Contact:  {"address", "locale", "availability", "consent"},
		biz.Template: {"category", "default_locale", "variables", "localizations"},
		biz.Route: {
			"category", "sources", "bindings", "availability", "default_locale",
			"max_age", "merge_window",
		},
		biz.Announcement: {"localizations", "audience", "start_time", "end_time"},
	}
	return append([]string{"display_name"}, fields[k]...)
}

func (a *API) manage(ctx context.Context, k biz.Kind, verb, method string, in proto.Message,
	obj configuration,
) (*biz.Edit, error) {
	actor, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	call, err := callFor(a.system, actor, "", method, in)
	if err != nil {
		return nil, err
	}
	e := &biz.Edit{Call: call, Kind: k, Verb: verb}
	if verb == "create" {
		return e, nil
	}
	var name, etag string
	if obj != nil {
		name, etag = obj.GetName(), obj.GetEtag()
	} else {
		if named, ok := in.(interface{ GetName() string }); ok {
			name = named.GetName()
		}
		if keyed, ok := in.(interface{ GetEtag() string }); ok {
			etag = keyed.GetEtag()
		}
	}
	e.ID, err = idFromName(name, collection(k))
	if err != nil {
		return nil, err
	}
	e.Expected, err = aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return nil, err
	}
	if req, ok := in.(interface{ GetRevision() int64 }); ok {
		e.Version = req.GetRevision()
	}
	if req, ok := in.(interface{ GetCandidateDigest() []byte }); ok {
		e.Digest = req.GetCandidateDigest()
	}
	if req, ok := in.(interface{ GetReason() string }); ok {
		e.Reason = req.GetReason()
	}
	return e, nil
}

func (a *API) write(ctx context.Context, k biz.Kind, verb, method string, in proto.Message,
	obj configuration,
) (*biz.Resource, error) {
	e, err := a.manage(ctx, k, verb, method, in, obj)
	if err != nil {
		return nil, err
	}
	if verb == "update" {
		req, ok := in.(interface{ GetUpdateMask() *fieldmaskpb.FieldMask })
		if !ok {
			return nil, biz.ErrIntegrity
		}
		e.Mask, err = aip.ResolveMask(req.GetUpdateMask(), obj, writable(k)...)
		if err != nil {
			return nil, err
		}
	}
	if obj != nil {
		e.Content, err = a.decode(ctx, e, obj)
		if err != nil {
			return nil, err
		}
	}
	switch req := in.(type) {
	case *v1.SubmitContactRequest:
		e.Verification.ID, err = idFromName(req.GetVerificationChannel(), collection(biz.Channel))
		if err != nil {
			return nil, err
		}
		e.Verification.Version = req.GetChannelRevision()
	case *v1.RotateChannelSecretRequest:
		if e.Expected == 0 {
			return nil, biz.ErrConflict
		}
		current, err := a.system.Get(ctx, e.Actor, biz.Channel, e.Reference)
		if err != nil {
			return nil, err
		}
		e.Content.Endpoint, err = dispatch.Endpoint(channelType(current.Definition.ChannelType),
			req.GetEndpoint())
		if err != nil {
			return nil, err
		}
	case *v1.WithdrawAnnouncementRequest:
		if e.Expected == 0 {
			return nil, biz.ErrConflict
		}
	}
	return a.system.Edit(ctx, e)
}

func (a *API) decode(ctx context.Context, e *biz.Edit, obj configuration) (biz.Definition, error) {
	switch v := obj.(type) {
	case *v1.Channel:
		return a.readChannel(ctx, e, v)
	case *v1.Contact:
		return readContact(v), nil
	case *v1.Template:
		return readTemplate(v)
	case *v1.NotificationRoute:
		return readRoute(v)
	case *v1.Announcement:
		return readAnnouncement(v)
	default:
		return biz.Definition{}, errorx.InvalidField("resource", "未知资源")
	}
}

func (a *API) readChannel(ctx context.Context, e *biz.Edit, v *v1.Channel) (biz.Definition, error) {
	typ := v.GetChannelType()
	if e.Verb == "update" && (v.GetEndpoint() != nil || typ != 0) {
		old, err := a.system.Get(ctx, e.Actor, biz.Channel, e.Reference)
		if err != nil {
			return biz.Definition{}, err
		}
		fixed := channelType(old.Definition.ChannelType)
		if typ != 0 && typ != fixed {
			return biz.Definition{}, errorx.InvalidField("channel_type", "渠道类型不可修改")
		}
		typ = fixed
	}
	d := biz.Definition{
		DisplayName: v.GetDisplayName(), ChannelType: channel(typ), RateLimit: v.GetRateLimit(),
		RequireReceipt: v.GetRequireReceipt(), Verification: v.GetVerification(),
		VerificationTemplate: v.GetVerificationTemplate(), TestTemplate: v.GetTestTemplate(),
	}
	if v.GetEndpoint() != nil {
		endpoint, err := dispatch.Endpoint(typ, v.GetEndpoint())
		if err != nil {
			return biz.Definition{}, err
		}
		d.Endpoint = endpoint
	}
	return d, nil
}
