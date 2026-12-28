package service

import (
	"context"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// CreateTemplate 新建模板草稿。
func (a *API) CreateTemplate(ctx context.Context, in *v1.CreateTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "create",
		v1.TemplateService_CreateTemplate_FullMethodName, in, in.GetTemplate())
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// GetTemplate 读取模板头或指定发布版本。
func (a *API) GetTemplate(ctx context.Context, in *v1.GetTemplateRequest) (*v1.Template, error) {
	r, err := a.get(ctx, biz.Template, in.GetName(), in.GetRevision())
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// ListTemplates 分页读取可见的模板配置。
func (a *API) ListTemplates(ctx context.Context, in *v1.ListTemplatesRequest) (*v1.ListTemplatesResponse, error) {
	rows, next, total, err := a.list(ctx, biz.Template, in)
	if err != nil {
		return nil, err
	}
	return &v1.ListTemplatesResponse{
		Templates:     convert(rows, templateView),
		NextPageToken: next, TotalSize: total,
	}, nil
}

// UpdateTemplate 按字段掩码修改模板草稿。
func (a *API) UpdateTemplate(ctx context.Context, in *v1.UpdateTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "update",
		v1.TemplateService_UpdateTemplate_FullMethodName, in, in.GetTemplate())
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// DeleteTemplate 软删除无引用的模板并返回墓碑。
func (a *API) DeleteTemplate(ctx context.Context, in *v1.DeleteTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "delete",
		v1.TemplateService_DeleteTemplate_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// SubmitTemplate 冻结模板候选内容并送审。
func (a *API) SubmitTemplate(ctx context.Context, in *v1.SubmitTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "submit",
		v1.TemplateService_SubmitTemplate_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// PublishTemplate 核实模板摘要和审批人后发布。
func (a *API) PublishTemplate(ctx context.Context, in *v1.PublishTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "publish",
		v1.TemplateService_PublishTemplate_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// RejectTemplate 将待审模板退回草稿。
func (a *API) RejectTemplate(ctx context.Context, in *v1.RejectTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "reject",
		v1.TemplateService_RejectTemplate_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}

// DisableTemplate 停用模板的指定版本或全部版本。
func (a *API) DisableTemplate(ctx context.Context, in *v1.DisableTemplateRequest) (*v1.Template, error) {
	r, err := a.write(ctx, biz.Template, "disable",
		v1.TemplateService_DisableTemplate_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return templateView(r), nil
}
