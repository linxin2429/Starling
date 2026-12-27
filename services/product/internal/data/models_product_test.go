package data

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// gormColumns 返回模型结构体各字段 gorm 标签中的列名。
func gormColumns(model any) []string {
	var out []string
	rt := reflect.TypeOf(model)
	for i := range rt.NumField() {
		for part := range strings.SplitSeq(rt.Field(i).Tag.Get("gorm"), ";") {
			if name, ok := strings.CutPrefix(part, "column:"); ok {
				out = append(out, name)
			}
		}
	}
	return out
}

// TestModelColumns 核对每个模型的表名与列清单：列清单（读取、写入与 RETURNING 共用）与模型字段一一对应，
// 只排除说明中列出的列（软删除标记、密文等不在通用读取中返回的列）。表结构由迁移集成测试核对。
func TestModelColumns(t *testing.T) {
	t.Parallel()
	tests := []struct {
		table    string
		model    interface{ TableName() string }
		columns  []string
		excluded []string
	}{
		{"product_category", categoryModel{}, categoryColumns, []string{"deleted_at", "sort_order_v2"}},
		{"product_category", categoryModel{}, categoryInsertColumns, []string{"deleted_at"}},
		{"product", productModel{}, productColumns, []string{"secret_cipher", "key_version", "deleted_at"}},
		{"product", productModel{}, productInsertColumns, []string{"deleted_at"}},
		{"product_key_route", routeModel{}, routeColumns, nil},
		{"product_tsl_draft", draftModel{}, draftColumns, nil},
		{"product_tsl_version", versionModel{}, versionColumns, []string{"row_bytes_v2", "column_count_v2"}},
		{"product_tsl_version", versionModel{}, versionInsertColumns, nil},
		{"product_tsl_ledger", ledgerModel{}, ledgerColumns, nil},
		{"product_script_draft", scriptDraftModel{}, scriptDraftColumns, nil},
		{"product_script_version", scriptVersionModel{}, scriptVersionColumns, nil},
		{"product_script_version", scriptVersionModel{}, scriptSummaryColumns, []string{"source"}},
		{"product_topic_class", topicClassModel{}, topicClassColumns, nil},
		{"product_tenant_usage", usageModel{}, usageColumns, nil},
	}
	for _, tt := range tests {
		t.Run(tt.table+"_"+strings.Join(tt.excluded, "_"), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.table, tt.model.TableName())
			want := slices.DeleteFunc(gormColumns(tt.model), func(c string) bool {
				return slices.Contains(tt.excluded, c)
			})
			assert.ElementsMatch(t, want, tt.columns)
		})
	}
	list := slices.DeleteFunc(slices.Clone(categoryColumns), func(c string) bool {
		return c == "thing_model" || c == "thing_model_sha256"
	})
	assert.Equal(t, list, categoryListColumns, "列表读取不含标准模板")
}
