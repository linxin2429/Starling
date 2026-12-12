package service

import (
	"context"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// accountName 是账号单例资源名。
const accountName = "account"

// accountUserPrefix 是 UpdateAccount 掩码路径中用户字段的前缀（user.display_name 等）。
const accountUserPrefix = "user."

// accountUpdatableFields 是 UpdateAccount 可更新的用户字段（去掉 user. 前缀后）。
var accountUpdatableFields = []string{"display_name", "email", "phone"}

// accountToProto 把本人账号转换为 API 表示（用户的邮箱、手机号为完整值；菜单显示名按语言 lang）。
func accountToProto(v *biz.AccountView, lang string) *iamv1.Account {
	t := v.Tenant
	out := &iamv1.Account{
		Name: accountName, User: userToProto(v.User), Tenant: tenantNamePrefix + t.ID.String(), TenantCode: t.Code,
		TenantDisplayName: t.DisplayName, RoleCodes: append([]string(nil), v.Grant.RoleCodes...),
		Permissions: append([]string(nil), v.Grant.Permissions...), DataScope: roleScopes[v.Grant.Scope.Scope],
		Etag: aip.Etag(v.User.User.Revision),
	}
	for i := range v.Menus {
		out.Menus = append(out.Menus, MenuToProto(&v.Menus[i], lang))
	}
	return out
}

// accountUpdateFromProto 把 UpdateAccountRequest 转换为修改输入。掩码路径为 user.display_name、user.email、user.phone
// （user 或 * 表示三者）；去掉 user. 前缀后以 account.user 为消息规范化（隐式掩码只取非零字段，清空邮箱 / 手机号须显式
// 掩码），掩码内的零值表示清除。etag 依次取 account.etag、account.user.etag、metadata if-match。
func accountUpdateFromProto(ctx context.Context, req *iamv1.UpdateAccountRequest) (biz.AccountUpdate, error) {
	user := req.GetAccount().GetUser()
	if user == nil {
		user = &iamv1.User{}
	}
	paths, err := accountMaskPaths(req.GetUpdateMask().GetPaths())
	if err != nil {
		return biz.AccountUpdate{}, err
	}
	mask, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: paths}, user, accountUpdatableFields...)
	if err != nil {
		return biz.AccountUpdate{}, err
	}
	var in biz.AccountUpdate
	if aip.MaskHas(mask, "display_name") {
		in.DisplayName = proto.String(user.GetDisplayName())
	}
	if aip.MaskHas(mask, "email") {
		in.Email = proto.String(user.GetEmail())
	}
	if aip.MaskHas(mask, "phone") {
		in.Phone = proto.String(user.GetPhone())
	}
	etag := req.GetAccount().GetEtag()
	if etag == "" {
		etag = user.GetEtag()
	}
	if in.ExpectedRevision, err = aip.ExpectedRevision(ctx, etag); err != nil {
		return biz.AccountUpdate{}, err
	}
	return in, nil
}

// accountMaskPaths 把账号的掩码路径转换为用户消息上的路径：user.<字段> 去掉前缀，user 展开为全部可更新字段，单独的 *
// 原样保留；其他路径返回 INVALID_ARGUMENT（field.update_mask）。
func accountMaskPaths(paths []string) ([]string, error) {
	if len(paths) == 1 && paths[0] == "*" {
		return paths, nil
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		switch field, ok := strings.CutPrefix(p, accountUserPrefix); {
		case p == "user":
			out = append(out, accountUpdatableFields...)
		case ok && field != "":
			out = append(out, field)
		default:
			return nil, biz.InvalidField("update_mask", "不支持更新字段 "+p)
		}
	}
	return out, nil
}
