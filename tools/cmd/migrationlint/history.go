package main

// 只记录 435472f 已合入且按 PG-52 不得重写的 25 项历史发现。
// 文件摘要覆盖 Up、Down 和注释，位置是原文件的一基行、列（右端点不含）。
// 具体依据和仍需评审的 PG-16 冲突见 docs/ops/deployment-lint.md，禁止为新迁移扩充。
type historicalFile struct {
	digest  string
	columns map[position]string
}

type position struct {
	rule             string
	line, start, end int
}

const (
	intRule   = "prefer-bigint-over-int"
	smallRule = "prefer-bigint-over-smallint"
	key       = "PG-63 要求密钥版本 integer，docs/standards/database-postgresql.md#10-敏感数据"
	usage     = "租户用量计数，核对 PG-16，docs/design/device.md#82-postgresql-表清单"
	version   = "数据密钥版本，docs/design/iam.md#82-postgresql-表清单"
	rate      = "应用限流参数，docs/design/iam.md#82-postgresql-表清单"
	tsl       = "物模型版本预算，核对 PG-16，docs/design/product.md#82-postgresql-表清单"
	ledger    = "累计列预算，核对 PG-16，docs/design/product.md#82-postgresql-表清单"
)

func history() map[string]historicalFile {
	return map[string]historicalFile{
		"services/device/internal/data/migrations/20261207010100_create_device.sql": {
			"91005a48f8209ab0d8367fbf139b6d21ad038b3db7e57484c247477c7d8a1e1d", map[position]string{
				{intRule, 14, 25, 32}: key,
			},
		},
		"services/device/internal/data/migrations/20261207010400_create_device_group.sql": {
			"7e5bee7ce8717b68a86eae1a8e21c6ea68a7fb427c3454e0f6a3a130d7bc521d", map[position]string{
				{intRule, 10, 18, 25}: "组成员数，核对 PG-16，docs/design/device.md#82-postgresql-表清单",
			},
		},
		"services/device/internal/data/migrations/20261207010500_create_device_tenant_usage.sql": {
			"c99cc84aa990ea44b2370f7a19ef20e34f8b7a8eaae8953dc80d0ee31cf5fb85", map[position]string{
				{intRule, 8, 23, 30}:  usage,
				{intRule, 9, 23, 30}:  usage,
				{intRule, 10, 23, 30}: usage,
				{intRule, 12, 23, 30}: usage,
				{intRule, 14, 23, 30}: usage,
			},
		},
		"services/device/internal/data/migrations/20261207010700_create_device_import_row.sql": {
			"6def47eb5dc409fe884dd6f5200b48cfe992f71d67219276f847114bc3763d70", map[position]string{
				{intRule, 8, 23, 30}: "导入行号，核对 PG-16，docs/design/device.md#82-postgresql-表清单",
			},
		},
		"services/iam/internal/data/migrations/20261111010100_create_tenant.sql": {
			"ebb8ee4873c360c76f342cc353c30617f347ceee7f0a9b541b8d3c9fc99d2516", map[position]string{
				{intRule, 54, 22, 29}: "目录版本，docs/design/iam.md#82-postgresql-表清单",
				{intRule, 92, 17, 24}: version,
				{intRule, 94, 17, 24}: version,
			},
		},
		"services/iam/internal/data/migrations/20261111010200_create_org.sql": {
			"b67c945019f9050b9789a282cfc3287c61fbab53554400bd106470d201489084", map[position]string{
				{intRule, 9, 20, 27}:    "排序值，核对 PG-16，docs/design/iam.md#82-postgresql-表清单",
				{smallRule, 12, 20, 28}: "部门深度 1 至 10，docs/design/iam.md#82-postgresql-表清单",
				{intRule, 63, 33, 40}:   key,
				{intRule, 70, 33, 40}:   "登录失败计数，核对 PG-16，docs/design/iam.md#82-postgresql-表清单",
			},
		},
		"services/iam/internal/data/migrations/20261111010500_create_app.sql": {
			"2650cab8a6f9ec2a1f3714121aa6b790e0c36a87c6497d0f8b493eef6332e14d", map[position]string{
				{intRule, 11, 22, 29}: rate,
				{intRule, 12, 22, 29}: rate,
				{intRule, 61, 19, 26}: key,
			},
		},
		"services/product/internal/data/migrations/20261206010100_create_category.sql": {
			"881dc217a822b3ff7046e82c69d78f475633a65a3e681b6da38c28fb3a9c6434", map[position]string{
				{intRule, 9, 24, 31}: "排序值，核对 PG-16，docs/design/product.md#82-postgresql-表清单",
			},
		},
		"services/product/internal/data/migrations/20261206010200_create_product.sql": {
			"d23bad7b1e79de5060621bd70081b283b41e62127a033f7e4c1fb765df207dd6", map[position]string{
				{intRule, 17, 25, 32}: key,
			},
		},
		"services/product/internal/data/migrations/20261206010300_create_thing_model.sql": {
			"2b6e7e3e435aa9813adf1475ef7a13d10cd1230baa1c635659b3c54cc3809ae5", map[position]string{
				{intRule, 53, 20, 27}:  tsl,
				{intRule, 54, 20, 27}:  tsl,
				{intRule, 101, 18, 25}: ledger,
				{intRule, 102, 18, 25}: ledger,
			},
		},
		"services/product/internal/data/migrations/20261206010500_create_tenant_usage.sql": {
			"842bd99fc4d4a2c2a8ffa70fdc37945b34cd2ed2559287a1bea9b039ba7117af", map[position]string{
				{intRule, 8, 19, 26}: "产品数量，核对 PG-16，docs/design/product.md#82-postgresql-表清单",
			},
		},
	}
}
