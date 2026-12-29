package service

import (
	"context"
	"encoding/hex"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/service/engine"
)

func version(v catalog.Version, err error) (*rulev1.RuleVersion, error) {
	if err != nil {
		return nil, err
	}
	def, err := definition(v.Spec.Draft)
	if err != nil {
		return nil, err
	}
	return &rulev1.RuleVersion{
		Name: versionName(v.RuleID, v.ID), VersionNumber: v.Revision, CreateTime: stamp(v.CreatedAt),
		Definition: def.legacy, AdvancedDefinition: def.advanced, CapabilityDigest: def.digest,
		Digest: hex.EncodeToString(v.Digest[:]),
		Dependencies: convert(v.Spec.References, func(d catalog.Dependency) *rulev1.RuleDependency {
			return &rulev1.RuleDependency{Kind: d.Kind, ResourceId: d.ID, Revision: d.Revision}
		}),
	}, nil
}

// GetRuleVersion 核对父规则后读取不可变逻辑版本。
func (s *Service) GetRuleVersion(ctx context.Context, in *rulev1.GetRuleVersionRequest) (*rulev1.RuleVersion, error) {
	q, err := s.lookup(ctx, in.GetName(), "versions")
	if err != nil {
		return nil, err
	}
	return version(single(s.Catalog.Versions(ctx, q)))
}

// ListRuleVersions 仅公开逻辑版本和固定依赖。
func (s *Service) ListRuleVersions(
	ctx context.Context,
	in *rulev1.ListRuleVersionsRequest,
) (*rulev1.ListRuleVersionsResponse, error) {
	page, err := loadList(ctx, s, in, s.Catalog.Versions)
	if err != nil {
		return nil, err
	}
	out := &rulev1.ListRuleVersionsResponse{TotalSize: page.total, NextPageToken: page.next}
	for vIndex := range page.rows {
		v := &page.rows[vIndex]
		msg, err := version(*v, nil)
		if err != nil {
			return nil, err
		}
		out.RuleVersions = append(out.RuleVersions, msg)
	}
	return out, nil
}

func release(r catalog.Release) *rulev1.RuleRelease {
	return &rulev1.RuleRelease{
		Name: releaseName(r.Version.RuleID, r.ID), Version: versionName(r.Version.RuleID, r.Version.ID),
		State:         rulev1.RuleRelease_State(rulev1.RuleRelease_State_value["STATE_"+r.State]),
		EffectiveTime: stamp(r.EffectiveAt), CatalogGeneration: r.Generation, ReadyReplicaCount: count(r.ReadyCount),
		PendingWaitCount: r.PendingWaitCount,
		FailureReason:    r.Failure, CreateTime: stamp(r.CreatedAt), UpdateTime: stamp(r.UpdatedAt),
	}
}

// GetRuleRelease 取发布状态和已确定的切换时间。
func (s *Service) GetRuleRelease(ctx context.Context, in *rulev1.GetRuleReleaseRequest) (*rulev1.RuleRelease, error) {
	q, err := s.lookup(ctx, in.GetName(), "releases")
	if err != nil {
		return nil, err
	}
	v, err := single(s.Catalog.Releases(ctx, q))
	if err != nil {
		return nil, err
	}
	return release(v), nil
}

// ListRuleReleases 分页读取候选、活动与退出记录。
func (s *Service) ListRuleReleases(
	ctx context.Context,
	in *rulev1.ListRuleReleasesRequest,
) (*rulev1.ListRuleReleasesResponse, error) {
	page, err := loadList(ctx, s, in, s.Catalog.Releases, "state")
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleReleasesResponse{
		RuleReleases: convert(page.rows, release), TotalSize: page.total, NextPageToken: page.next,
	}, nil
}

// ListRuleComponents 从同一编译器注册表读取组件、出口和权限边界。
func (s *Service) ListRuleComponents(
	ctx context.Context,
	in *rulev1.ListRuleComponentsRequest,
) (*rulev1.ListRuleComponentsResponse, error) {
	q, pg, err := s.page(ctx, in)
	if err != nil {
		return nil, err
	}
	all := engine.Components()
	first := min(q.Skip, len(all))
	rows, token, err := pagination.Finish(s.Pages, pg, all[first:min(first+q.Limit, len(all))])
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleComponentsResponse{
		RuleComponents: rows,
		TotalSize:      count(int64(len(all))),
		NextPageToken:  token,
	}, nil
}

func trace(v ruleengine.Trace) *rulev1.RuleTrace {
	return &rulev1.RuleTrace{Path: v.Path, Kind: "NODE", State: string(v.Truth), Reason: v.Reason, Object: v.NodeID}
}

func diagnostic(v catalog.Diagnostic) *rulev1.RuleDiagnostic {
	return &rulev1.RuleDiagnostic{
		Name: ruleName(v.RuleID) + "/diagnostics/" + v.ID, Binding: bindingName(v.RuleID, v.BindingID),
		Version: versionName(v.RuleID, v.VersionID), Device: resource("devices", v.DeviceID),
		CreateTime: stamp(v.CreatedAt), ExpireTime: stamp(v.ExpiresAt), Limit: count(v.MaxRecords),
		Duration: durationpb.New(v.ExpiresAt.Sub(v.CreatedAt)), Traces: convert(v.Trace, trace),
	}
}

// CreateRuleDiagnostic 固定单设备、绑定和版本，缺省最多十分钟或一百条。
func (s *Service) CreateRuleDiagnostic(
	ctx context.Context,
	in *rulev1.CreateRuleDiagnosticRequest,
) (*rulev1.RuleDiagnostic, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	r := in.GetRuleDiagnostic()
	var d catalog.Diagnostic
	if d.RuleID, err = root(in.GetParent(), "rules"); err != nil {
		return nil, err
	}
	if d.DeviceID, err = root(r.GetDevice(), "devices"); err != nil {
		return nil, err
	}
	if d.BindingID, err = inRule(r.GetBinding(), d.RuleID, "bindings"); err != nil {
		return nil, err
	}
	if d.VersionID, err = inRule(r.GetVersion(), d.RuleID, "versions"); err != nil {
		return nil, err
	}
	ttl := 10 * time.Minute
	if r.GetDuration() != nil {
		ttl = r.GetDuration().AsDuration()
	}
	d.MaxRecords = int64(r.GetLimit())
	if d.MaxRecords == 0 {
		d.MaxRecords = 100
	}
	v, err := s.Catalog.StartDiagnostic(ctx, ch, d, ttl)
	if err != nil {
		return nil, err
	}
	return diagnostic(v), nil
}

// GetRuleDiagnostic 读取已裁剪轨迹，成功前必须完成访问审计。
func (s *Service) GetRuleDiagnostic(
	ctx context.Context,
	in *rulev1.GetRuleDiagnosticRequest,
) (*rulev1.RuleDiagnostic, error) {
	q, err := s.lookup(ctx, in.GetName(), "diagnostics")
	if err != nil {
		return nil, err
	}
	v, err := single(s.Catalog.Diagnostics(ctx, q))
	if err != nil {
		return nil, err
	}
	if err := s.Catalog.Audit(ctx, catalog.Change{Actor: q.Actor, Method: "GetRuleDiagnostic"}, q.RuleID); err != nil {
		return nil, err
	}
	return diagnostic(v), nil
}

// ListRuleDiagnostics 按可见对象分页返回会话摘要。
func (s *Service) ListRuleDiagnostics(
	ctx context.Context,
	in *rulev1.ListRuleDiagnosticsRequest,
) (*rulev1.ListRuleDiagnosticsResponse, error) {
	page, err := loadList(ctx, s, in, s.Catalog.Diagnostics)
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleDiagnosticsResponse{
		RuleDiagnostics: convert(page.rows, diagnostic), TotalSize: page.total, NextPageToken: page.next,
	}, nil
}

// DeleteRuleDiagnostic 停止采样并撤销轨迹读取。
func (s *Service) DeleteRuleDiagnostic(
	ctx context.Context,
	in *rulev1.DeleteRuleDiagnosticRequest,
) (*emptypb.Empty, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	rule, id, err := child(in.GetName(), "rules", "diagnostics")
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, s.Catalog.StopDiagnostic(ctx, ch, rule, id)
}
