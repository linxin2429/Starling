package service

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func (s *Server) alarmTemplates() collection[*v1.AlarmTemplate] {
	return collection[*v1.AlarmTemplate]{
		s: s, kind: biz.Template, name: "alarmTemplates", read: parseAlarmTemplate, view: alarmTemplate,
		paths: []string{"display_name", "spec", "overridable"},
	}
}

// CreateAlarmTemplate 创建告警模板。
func (s *Server) CreateAlarmTemplate(ctx context.Context, in *v1.CreateAlarmTemplateRequest,
) (*v1.AlarmTemplate, error) {
	return s.alarmTemplates().create(ctx, in, v1.AlarmTemplateService_CreateAlarmTemplate_FullMethodName,
		in.GetAlarmTemplate())
}

// GetAlarmTemplate 读取告警模板。
func (s *Server) GetAlarmTemplate(ctx context.Context, in *v1.GetAlarmTemplateRequest) (*v1.AlarmTemplate, error) {
	return s.alarmTemplates().get(ctx, in, v1.AlarmTemplateService_GetAlarmTemplate_FullMethodName)
}

// ListAlarmTemplates 分页读取告警模板。
func (s *Server) ListAlarmTemplates(ctx context.Context, in *v1.ListAlarmTemplatesRequest,
) (*v1.ListAlarmTemplatesResponse, error) {
	result, err := s.alarmTemplates().list(ctx, in, v1.AlarmTemplateService_ListAlarmTemplates_FullMethodName)
	if err != nil {
		return nil, err
	}
	return &v1.ListAlarmTemplatesResponse{
		AlarmTemplates: result.rows,
		NextPageToken:  result.token, TotalSize: result.total,
	}, nil
}

// UpdateAlarmTemplate 按字段掩码和控制版本修改告警模板。
func (s *Server) UpdateAlarmTemplate(ctx context.Context, in *v1.UpdateAlarmTemplateRequest,
) (*v1.AlarmTemplate, error) {
	return s.alarmTemplates().update(ctx, in, v1.AlarmTemplateService_UpdateAlarmTemplate_FullMethodName,
		in.GetAlarmTemplate(), in.GetUpdateMask())
}

// DeleteAlarmTemplate 撤销并保留墓碑以识别已删除的告警模板。
func (s *Server) DeleteAlarmTemplate(ctx context.Context, in *v1.DeleteAlarmTemplateRequest) (*emptypb.Empty, error) {
	return s.alarmTemplates().remove(ctx, in, v1.AlarmTemplateService_DeleteAlarmTemplate_FullMethodName)
}

// PublishAlarmTemplate 固定当前授权并发布告警模板。
func (s *Server) PublishAlarmTemplate(ctx context.Context, in *v1.PublishAlarmTemplateRequest,
) (*v1.AlarmTemplate, error) {
	return s.alarmTemplates().publish(ctx, in, v1.AlarmTemplateService_PublishAlarmTemplate_FullMethodName,
		"published", 0)
}

func (s *Server) alarmPolicies() collection[*v1.AlarmPolicy] {
	return collection[*v1.AlarmPolicy]{
		s: s, kind: biz.Policy, name: "alarmPolicies", read: parseAlarmPolicy, view: alarmPolicy,
		paths: []string{
			"display_name", "level", "spec", "template_id", "template_revision", "route",
			"notify_clear", "escalations", "storm", "inhibition",
		},
	}
}

// CreateAlarmPolicy 创建告警策略。
func (s *Server) CreateAlarmPolicy(ctx context.Context, in *v1.CreateAlarmPolicyRequest) (*v1.AlarmPolicy, error) {
	return s.alarmPolicies().create(ctx, in, v1.AlarmPolicyService_CreateAlarmPolicy_FullMethodName,
		in.GetAlarmPolicy())
}

// GetAlarmPolicy 读取告警策略。
func (s *Server) GetAlarmPolicy(ctx context.Context, in *v1.GetAlarmPolicyRequest) (*v1.AlarmPolicy, error) {
	return s.alarmPolicies().get(ctx, in, v1.AlarmPolicyService_GetAlarmPolicy_FullMethodName)
}

// ListAlarmPolicies 分页读取告警策略。
func (s *Server) ListAlarmPolicies(ctx context.Context, in *v1.ListAlarmPoliciesRequest,
) (*v1.ListAlarmPoliciesResponse, error) {
	result, err := s.alarmPolicies().list(ctx, in, v1.AlarmPolicyService_ListAlarmPolicies_FullMethodName)
	if err != nil {
		return nil, err
	}
	return &v1.ListAlarmPoliciesResponse{
		AlarmPolicies: result.rows,
		NextPageToken: result.token, TotalSize: result.total,
	}, nil
}

// UpdateAlarmPolicy 按字段掩码和控制版本修改告警策略。
func (s *Server) UpdateAlarmPolicy(ctx context.Context, in *v1.UpdateAlarmPolicyRequest) (*v1.AlarmPolicy, error) {
	return s.alarmPolicies().update(ctx, in, v1.AlarmPolicyService_UpdateAlarmPolicy_FullMethodName,
		in.GetAlarmPolicy(), in.GetUpdateMask())
}

// DeleteAlarmPolicy 撤销并保留墓碑以识别已删除的告警策略。
func (s *Server) DeleteAlarmPolicy(ctx context.Context, in *v1.DeleteAlarmPolicyRequest) (*emptypb.Empty, error) {
	return s.alarmPolicies().remove(ctx, in, v1.AlarmPolicyService_DeleteAlarmPolicy_FullMethodName)
}

// PublishAlarmPolicy 固定当前授权并发布告警策略。
func (s *Server) PublishAlarmPolicy(ctx context.Context, in *v1.PublishAlarmPolicyRequest) (*v1.AlarmPolicy, error) {
	return s.alarmPolicies().publish(ctx, in, v1.AlarmPolicyService_PublishAlarmPolicy_FullMethodName, "published", 0)
}

// RollbackAlarmPolicy 按新授权重新发布指定修订的告警策略。
func (s *Server) RollbackAlarmPolicy(ctx context.Context, in *v1.RollbackAlarmPolicyRequest) (*v1.AlarmPolicy, error) {
	return s.alarmPolicies().publish(ctx, in, v1.AlarmPolicyService_RollbackAlarmPolicy_FullMethodName,
		"rolled_back", in.GetRevision())
}

// DisableAlarmPolicy 立即阻断后续自动处置并异步停用告警策略。
func (s *Server) DisableAlarmPolicy(ctx context.Context, in *v1.DisableAlarmPolicyRequest) (*v1.AlarmPolicy, error) {
	return s.alarmPolicies().publish(ctx, in, v1.AlarmPolicyService_DisableAlarmPolicy_FullMethodName, "disabled", 0)
}

func (s *Server) alarmSilences() collection[*v1.AlarmSilence] {
	return collection[*v1.AlarmSilence]{
		s: s, kind: biz.Silence, name: "alarmSilences", read: parseAlarmSilence, view: alarmSilence,
		paths: []string{
			"display_name", "policy_id", "device_ids", "levels",
			"start_time", "end_time", "weekly", "reason",
		},
	}
}

// CreateAlarmSilence 创建告警静默。
func (s *Server) CreateAlarmSilence(ctx context.Context, in *v1.CreateAlarmSilenceRequest) (*v1.AlarmSilence, error) {
	return s.alarmSilences().create(ctx, in, v1.AlarmSilenceService_CreateAlarmSilence_FullMethodName,
		in.GetAlarmSilence())
}

// GetAlarmSilence 读取告警静默。
func (s *Server) GetAlarmSilence(ctx context.Context, in *v1.GetAlarmSilenceRequest) (*v1.AlarmSilence, error) {
	return s.alarmSilences().get(ctx, in, v1.AlarmSilenceService_GetAlarmSilence_FullMethodName)
}

// ListAlarmSilences 分页读取告警静默。
func (s *Server) ListAlarmSilences(ctx context.Context, in *v1.ListAlarmSilencesRequest,
) (*v1.ListAlarmSilencesResponse, error) {
	result, err := s.alarmSilences().list(ctx, in, v1.AlarmSilenceService_ListAlarmSilences_FullMethodName)
	if err != nil {
		return nil, err
	}
	return &v1.ListAlarmSilencesResponse{
		AlarmSilences: result.rows,
		NextPageToken: result.token, TotalSize: result.total,
	}, nil
}

// UpdateAlarmSilence 按字段掩码和控制版本修改告警静默。
func (s *Server) UpdateAlarmSilence(ctx context.Context, in *v1.UpdateAlarmSilenceRequest) (*v1.AlarmSilence, error) {
	return s.alarmSilences().update(ctx, in, v1.AlarmSilenceService_UpdateAlarmSilence_FullMethodName,
		in.GetAlarmSilence(), in.GetUpdateMask())
}

// DeleteAlarmSilence 撤销并保留墓碑以识别已删除的告警静默。
func (s *Server) DeleteAlarmSilence(ctx context.Context, in *v1.DeleteAlarmSilenceRequest) (*emptypb.Empty, error) {
	return s.alarmSilences().remove(ctx, in, v1.AlarmSilenceService_DeleteAlarmSilence_FullMethodName)
}

func (s *Server) onCallGroups() collection[*v1.OnCallGroup] {
	return collection[*v1.OnCallGroup]{
		s: s, kind: biz.OnCall, name: "onCallGroups", read: parseOnCallGroup, view: onCallGroup,
		paths: []string{
			"display_name", "time_zone", "tzdb_version", "anchor_date", "weeks",
			"shifts", "exceptions", "fallback_user_ids",
		},
	}
}

// CreateOnCallGroup 创建值班组。
func (s *Server) CreateOnCallGroup(ctx context.Context, in *v1.CreateOnCallGroupRequest) (*v1.OnCallGroup, error) {
	return s.onCallGroups().create(ctx, in, v1.OnCallGroupService_CreateOnCallGroup_FullMethodName, in.GetOnCallGroup())
}

// GetOnCallGroup 读取值班组。
func (s *Server) GetOnCallGroup(ctx context.Context, in *v1.GetOnCallGroupRequest) (*v1.OnCallGroup, error) {
	return s.onCallGroups().get(ctx, in, v1.OnCallGroupService_GetOnCallGroup_FullMethodName)
}

// ListOnCallGroups 分页读取值班组。
func (s *Server) ListOnCallGroups(ctx context.Context, in *v1.ListOnCallGroupsRequest,
) (*v1.ListOnCallGroupsResponse, error) {
	result, err := s.onCallGroups().list(ctx, in, v1.OnCallGroupService_ListOnCallGroups_FullMethodName)
	if err != nil {
		return nil, err
	}
	return &v1.ListOnCallGroupsResponse{
		OnCallGroups: result.rows, NextPageToken: result.token,
		TotalSize: result.total,
	}, nil
}

// UpdateOnCallGroup 按字段掩码和控制版本修改值班组。
func (s *Server) UpdateOnCallGroup(ctx context.Context, in *v1.UpdateOnCallGroupRequest) (*v1.OnCallGroup, error) {
	return s.onCallGroups().update(ctx, in, v1.OnCallGroupService_UpdateOnCallGroup_FullMethodName,
		in.GetOnCallGroup(), in.GetUpdateMask())
}

// DeleteOnCallGroup 撤销并保留墓碑以识别已删除的值班组。
func (s *Server) DeleteOnCallGroup(ctx context.Context, in *v1.DeleteOnCallGroupRequest) (*emptypb.Empty, error) {
	return s.onCallGroups().remove(ctx, in, v1.OnCallGroupService_DeleteOnCallGroup_FullMethodName)
}

// PublishOnCallGroup 固定当前授权并发布值班组。
func (s *Server) PublishOnCallGroup(ctx context.Context, in *v1.PublishOnCallGroupRequest) (*v1.OnCallGroup, error) {
	return s.onCallGroups().publish(ctx, in, v1.OnCallGroupService_PublishOnCallGroup_FullMethodName, "published", 0)
}
