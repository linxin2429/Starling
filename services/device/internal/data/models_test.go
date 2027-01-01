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

// TestModelColumns 核对每个模型的表名与列清单：列清单（读取、写入与 RETURNING 共用）与模型字段一一对应，只排除说明中
// 列出的列（软删除标记、密文等不在通用读取中返回的列）。模型与表结构的一致性由迁移集成测试核对（TestModelsMatchSchema）。
func TestModelColumns(t *testing.T) {
	t.Parallel()
	tests := []struct {
		table    string
		model    interface{ TableName() string }
		columns  []string
		excluded []string
	}{
		// 创建途径与注册时间由数据库默认值填充，注册用例接入前没有通用读取方。
		{"device", deviceModel{}, deviceColumns, []string{
			"secret_cipher", "key_version", "deleted_at", "create_source", "registered_at",
		}},
		{"device", deviceModel{}, deviceInsertColumns, []string{"deleted_at", "create_source", "registered_at"}},
		{"device_connectivity", connectivityModel{}, connectivityColumns, nil},
		{"device_product_state", productStateModel{}, productStateColumns, nil},
		{"device_group", groupModel{}, groupColumns, []string{"deleted_at", "member_count_v2"}},
		{"device_group_member", groupMemberModel{}, groupMemberColumns, nil},
		{"device_tenant_usage", usageModel{}, usageColumns, nil},
		{"device_task", taskModel{}, taskColumns, nil},
		{"device_import_row", importRowModel{}, importRowColumns, []string{"row_number_v2"}},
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
}
