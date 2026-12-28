package service

import (
	"context"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// CreateContact 新建联系人草稿。
func (a *API) CreateContact(ctx context.Context, in *v1.CreateContactRequest) (*v1.Contact, error) {
	r, err := a.write(ctx, biz.Contact, "create",
		v1.ContactService_CreateContact_FullMethodName, in, in.GetContact())
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}

// GetContact 读取联系人头或指定发布版本。
func (a *API) GetContact(ctx context.Context, in *v1.GetContactRequest) (*v1.Contact, error) {
	r, err := a.get(ctx, biz.Contact, in.GetName(), in.GetRevision())
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}

// ListContacts 分页读取可见的联系人配置。
func (a *API) ListContacts(ctx context.Context, in *v1.ListContactsRequest) (*v1.ListContactsResponse, error) {
	rows, next, total, err := a.list(ctx, biz.Contact, in)
	if err != nil {
		return nil, err
	}
	return &v1.ListContactsResponse{
		Contacts: convert(rows, contactView), NextPageToken: next,
		TotalSize: total,
	}, nil
}

// UpdateContact 按字段掩码修改联系人草稿。
func (a *API) UpdateContact(ctx context.Context, in *v1.UpdateContactRequest) (*v1.Contact, error) {
	r, err := a.write(ctx, biz.Contact, "update",
		v1.ContactService_UpdateContact_FullMethodName, in, in.GetContact())
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}

// DeleteContact 软删除无引用的联系人并返回墓碑。
func (a *API) DeleteContact(ctx context.Context, in *v1.DeleteContactRequest) (*v1.Contact, error) {
	r, err := a.write(ctx, biz.Contact, "delete",
		v1.ContactService_DeleteContact_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}

// SubmitContact 冻结联系人候选内容并送审。
func (a *API) SubmitContact(ctx context.Context, in *v1.SubmitContactRequest) (*v1.Contact, error) {
	r, err := a.write(ctx, biz.Contact, "submit",
		v1.ContactService_SubmitContact_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}

// RejectContact 将待审联系人退回草稿。
func (a *API) RejectContact(ctx context.Context, in *v1.RejectContactRequest) (*v1.Contact, error) {
	r, err := a.write(ctx, biz.Contact, "reject",
		v1.ContactService_RejectContact_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}

// DisableContact 停用联系人的指定版本或全部版本。
func (a *API) DisableContact(ctx context.Context, in *v1.DisableContactRequest) (*v1.Contact, error) {
	r, err := a.write(ctx, biz.Contact, "disable",
		v1.ContactService_DisableContact_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return contactView(r), nil
}
