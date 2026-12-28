package sinkwire

import (
	"slices"
	"strings"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Credential 将一次性输入转换成可擦除的独立副本。
func Credential(v *v1.SinkCredential) *biz.Credential {
	if v == nil {
		return nil
	}
	c := &biz.Credential{SigningKey: slices.Clone(v.GetSigningKey())}
	switch x := v.GetAuthentication().(type) {
	case *v1.SinkCredential_Account:
		c.Scheme, c.Login, c.Secret = "account", x.Account.GetLogin(), slices.Clone(x.Account.GetSecret())
	case *v1.SinkCredential_Token:
		c.Scheme, c.Secret = "token", []byte(x.Token)
	case *v1.SinkCredential_Certificate:
		c.Scheme, c.Chain, c.Secret = "certificate", slices.Clone(x.Certificate.GetChain()),
			slices.Clone(x.Certificate.GetPrivateKey())
	case *v1.SinkCredential_AccessKey:
		c.Scheme, c.Login, c.Secret = "access_key", x.AccessKey.GetLogin(), slices.Clone(x.AccessKey.GetSecret())
	}
	return c
}

func toCredential(c *biz.Credential) *v1.SinkCredential {
	v := &v1.SinkCredential{SigningKey: slices.Clone(c.SigningKey)}
	switch c.Scheme {
	case "account":
		v.Authentication = &v1.SinkCredential_Account{Account: &v1.SinkAccount{
			Login:  c.Login,
			Secret: slices.Clone(c.Secret),
		}}
	case "token":
		v.Authentication = &v1.SinkCredential_Token{Token: string(c.Secret)}
	case "certificate":
		v.Authentication = &v1.SinkCredential_Certificate{Certificate: &v1.SinkCertificate{
			Chain: slices.Clone(c.Chain), PrivateKey: slices.Clone(c.Secret),
		}}
	case "access_key":
		v.Authentication = &v1.SinkCredential_AccessKey{AccessKey: &v1.SinkAccount{
			Login:  c.Login,
			Secret: slices.Clone(c.Secret),
		}}
	}
	return v
}

// Response 生成独立的 gRPC 机密响应；调用方随后擦除原始材料。
func Response(m *biz.Material) *v1.AuthorizeSinkAttemptResponse {
	purpose := v1.AuthorizeSinkAttemptResponse_Purpose_value["PURPOSE_"+m.Purpose]
	v := &v1.AuthorizeSinkAttemptResponse{
		Purpose:  v1.AuthorizeSinkAttemptResponse_Purpose(purpose),
		TargetId: m.TargetID, TargetRevision: m.Revision, PolicyRevision: m.Policy, ActionId: m.ActionID,
		PermitExpireTime: Timestamp(m.PermitUntil), AuthorizationDigest: slices.Clone(m.Authorization[:]),
		CredentialVersion: m.CredentialVersion, Destination: ToDestination(&m.Config),

		Payload: slices.Clone(m.Payload), PayloadSizeBytes: m.Size, EventTime: Timestamp(m.EventTime),
		WriteTime: Timestamp(m.WriteTime), Signature: m.Signature, DeadlineTime: Timestamp(m.Deadline),
	}
	if m.Config.SignsRequest() {
		v.Credential = toCredential(&m.Credential)
	} else {
		v.TransportIdentity = transport(&m.Credential)
	}
	if m.Purpose == biz.Send && m.Config.Protocol == biz.Kafka {
		v.PartitionKey = slices.Clone(m.PartitionKey[:])
	}
	if m.Purpose != biz.ProbeOnly {
		v.PayloadDigest = slices.Clone(m.Digest[:])
	}
	return v
}

// Material 核对响应基本形状；用途、租约、内容和本地审批在 Worker 中再次比对。
func Material(tenant string, v *v1.AuthorizeSinkAttemptResponse) (*biz.Material, error) {
	purpose := strings.TrimPrefix(v.GetPurpose().String(), "PURPOSE_")
	d := Destination(v.GetDestination())
	if d == nil || len(v.GetAuthorizationDigest()) != 32 ||
		(purpose != biz.ProbeOnly && len(v.GetPayloadDigest()) != 32) {
		return nil, biz.ErrDenied
	}
	credential := identity(d, v)
	if credential == nil {
		return nil, biz.ErrDenied
	}
	m := &biz.Material{
		TenantID: tenant, TargetID: v.GetTargetId(), Revision: v.GetTargetRevision(), Policy: v.GetPolicyRevision(),
		Purpose: purpose, ActionID: v.GetActionId(), PermitUntil: instant(v.GetPermitExpireTime()),
		Authorization: [32]byte(v.GetAuthorizationDigest()), CredentialVersion: v.GetCredentialVersion(),
		Config: *d, Credential: *credential, Payload: v.GetPayload(), Size: v.GetPayloadSizeBytes(),
		EventTime: instant(v.GetEventTime()), WriteTime: instant(v.GetWriteTime()), Signature: v.GetSignature(),
		Deadline: instant(v.GetDeadlineTime()),
	}
	if purpose == biz.Send && m.Config.Protocol == biz.Kafka {
		if len(v.GetPartitionKey()) != 32 {
			m.Clear()
			return nil, biz.ErrDenied
		}
		m.PartitionKey = [32]byte(v.GetPartitionKey())
	}
	if purpose != biz.ProbeOnly {
		m.Digest = [32]byte(v.GetPayloadDigest())
	}
	return m, nil
}

func transport(c *biz.Credential) *v1.SinkTransportIdentity {
	v := &v1.SinkTransportIdentity{}
	switch c.Scheme {
	case "account":
		v.Authentication = &v1.SinkTransportIdentity_Account{Account: &v1.SinkAccount{
			Login: c.Login, Secret: slices.Clone(c.Secret),
		}}
	case "certificate":
		v.Authentication = &v1.SinkTransportIdentity_Certificate{Certificate: &v1.SinkCertificate{
			Chain: slices.Clone(c.Chain), PrivateKey: slices.Clone(c.Secret),
		}}
	case "access_key":
		v.Authentication = &v1.SinkTransportIdentity_AccessKey{AccessKey: &v1.SinkAccount{
			Login: c.Login, Secret: slices.Clone(c.Secret),
		}}
	}
	return v
}

func identity(d *biz.Destination, v *v1.AuthorizeSinkAttemptResponse) *biz.Credential {
	if d.SignsRequest() {
		if v.GetTransportIdentity() != nil {
			return nil
		}
		return Credential(v.GetCredential())
	}
	if v.GetCredential() != nil {
		return nil
	}
	switch x := v.GetTransportIdentity().GetAuthentication().(type) {
	case *v1.SinkTransportIdentity_Account:
		return &biz.Credential{
			Scheme: "account", Login: x.Account.GetLogin(),
			Secret: slices.Clone(x.Account.GetSecret()),
		}
	case *v1.SinkTransportIdentity_Certificate:
		return &biz.Credential{
			Scheme: "certificate", Chain: slices.Clone(x.Certificate.GetChain()),
			Secret: slices.Clone(x.Certificate.GetPrivateKey()),
		}
	case *v1.SinkTransportIdentity_AccessKey:
		return &biz.Credential{
			Scheme: "access_key", Login: x.AccessKey.GetLogin(),
			Secret: slices.Clone(x.AccessKey.GetSecret()),
		}
	default:
		return nil
	}
}
