package migrations

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/protocol/tsl"
)

// seedTemplate 匹配种子迁移中的一个模板：thing_model、thing_model_sha256 与品类编码。
var seedTemplate = regexp.MustCompile(`(?s)SET thing_model\s+= '([^']*)',\s+thing_model_sha256 = '([0-9a-f]{64})'` +
	`.*?WHERE id = '[0-9a-f-]{36}' AND code = '([a-z_]+)';`)

// TestSeedCategoryTemplates 校验标准模板种子（设计第 8.2 节）：严格解析与结构校验通过，以空台账、默认扩展阈值规划
// 没有任何问题（首次发布必然成功），种子字节是规范输出且摘要一致，属性不超过 20 个。
func TestSeedCategoryTemplates(t *testing.T) {
	t.Parallel()
	raw, err := FS.ReadFile("20261206030100_seed_category_templates.sql")
	require.NoError(t, err)
	up, _, found := strings.Cut(string(raw), "-- +goose Down")
	require.True(t, found)
	matches := seedTemplate.FindAllStringSubmatch(up, -1)
	codes := make([]string, 0, len(matches))
	for _, m := range matches {
		codes = append(codes, m[3])
	}
	require.Equal(t, []string{"temp_humidity_sensor", "smart_meter", "water_pump", "smart_plug"}, codes)

	for _, m := range matches {
		doc, sha, code := []byte(m[1]), m[2], m[3]
		t.Run(code, func(t *testing.T) {
			t.Parallel()
			model, err := tsl.Parse(doc)
			require.NoError(t, err)
			require.NoError(t, model.Validate())
			plan, err := (&tsl.Ledger{}).Plan(model, tsl.PlanOptions{TextExtThreshold: tsl.DefaultTextExtThreshold})
			require.NoError(t, err)
			assert.Empty(t, plan.Errors(), "空台账规划没有错误级问题")
			assert.Empty(t, plan.Issues, "首次发布没有收紧项")
			out, err := model.Marshal()
			require.NoError(t, err)
			assert.Equal(t, string(doc), string(out), "种子为规范形式")
			assert.Equal(t, tsl.Digest(doc), sha)
			assert.LessOrEqual(t, len(model.Properties), 20)
			assert.Empty(t, model.Modules, "模板只含默认模块的通用要素")
		})
	}
}
