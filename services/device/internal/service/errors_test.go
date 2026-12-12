package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// TestErrorsMatchProto 校验 biz 哨兵与 DeviceErrorReason 一一对应：reason 相同、错误类别相同、都有英文模板。
func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	byReason := map[string]*errorx.Error{}
	for _, e := range allErrors {
		require.NotContains(t, byReason, e.Reason(), "重复的哨兵")
		byReason[e.Reason()] = e
	}
	for num, name := range devicev1.DeviceErrorReason_name {
		if num == 0 {
			continue
		}
		r := devicev1.DeviceErrorReason(num)
		reason := strings.TrimPrefix(name, "DEVICE_ERROR_REASON_")
		require.Equal(t, reason, r.Reason())
		e, ok := byReason[reason]
		if !assert.True(t, ok, "biz 缺少 %s 的哨兵", reason) {
			continue
		}
		assert.Equal(t, int32(r.Code()), int32(e.Code()), "%s 的错误类别与 proto 不一致", reason)
		assert.Contains(t, englishMessages, reason, "%s 缺少英文模板", reason)
		assert.NotEmpty(t, e.Message())
	}
	assert.Len(t, byReason, len(devicev1.DeviceErrorReason_name)-1, "biz 中有 proto 未定义的 reason")
	assert.Len(t, englishMessages, len(byReason), "英文模板与哨兵一一对应")
}

func TestRegisterMessages(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	cases := []struct {
		reason string
		meta   []string
		en, zh string
	}{
		{
			"DEVICE_NAME_DUPLICATED",
			[]string{"device_name", "dev-0001"},
			"A device named dev-0001 already exists in the product", "产品内已有同名设备",
		},
		{
			"DEVICE_NODE_TYPE_UNSUPPORTED",
			[]string{"node_type", "edge"},
			"Devices cannot be registered under products of node type edge", "产品的节点类型不支持登记设备",
		},
		{
			"DEVICE_TASK_FILE_UNAVAILABLE",
			[]string{"file", "result", "rule", "not_ready"},
			"The result file result is unavailable (not_ready)", "任务的结果文件不可下载",
		},
	}
	byReason := map[string]*errorx.Error{}
	for _, e := range allErrors {
		byReason[e.Reason()] = e
	}
	for _, c := range cases {
		t.Run(c.reason, func(t *testing.T) {
			t.Parallel()
			e := errorx.From(byReason[c.reason].WithMetadata(c.meta...))
			assert.Equal(t, c.en, catalog.Localize(e, errorx.LangEnUS))
			assert.Equal(t, c.zh, catalog.Localize(e, errorx.LangZhCN))
		})
	}
}
