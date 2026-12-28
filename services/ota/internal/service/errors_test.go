package service

import (
	"testing"

	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/ota/internal/biz"
)

// TestErrorsMatchProto 保证每个有效 reason 都有同类别的领域错误及中英文消息。
func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	pending := make(map[string]otav1.OtaErrorReason)
	for n := range otav1.OtaErrorReason_name {
		if n != 0 {
			r := otav1.OtaErrorReason(n)
			pending[r.Reason()] = r
		}
	}
	for _, err := range []*errorx.Error{
		biz.ErrPackageNotFound, biz.ErrProductNotFound, biz.ErrDeviceNotFound,
		biz.ErrPackageDuplicated, biz.ErrPackageStateInvalid, biz.ErrPackageUploadInvalid,
		biz.ErrPackageInUse, biz.ErrPackageLimitExceeded, biz.ErrSigningKeyUnavailable,
		biz.ErrDownloadProtocolUnsupported, biz.ErrJobEnded,
	} {
		r, ok := pending[err.Reason()]
		if !ok || errorx.Code(r.Code()) != err.Code() {
			t.Errorf("错误原因重复、未登记或类别不符 %s", err.Reason())
		}
		delete(pending, err.Reason())
		zh := catalog.Localize(err, errorx.LangZhCN)
		en := catalog.Localize(err, errorx.LangEnUS)
		if zh == "" || zh != err.Message() || en == "" || en == zh {
			t.Errorf("%s 缺少有效的中英文模板", err.Reason())
		}
	}
	if len(pending) != 0 {
		t.Errorf("未实现的错误原因 %v", pending)
	}
}
