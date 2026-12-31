package main

import (
	"strings"
	"testing"
)

func TestSecretColumns(t *testing.T) {
	for _, tc := range []struct {
		name string
		ups  []string
		want []string // 每项须出现在对应的失败中
	}{
		{"密文与版本", []string{`CREATE TABLE a (secret_cipher bytea NOT NULL, key_version integer NOT NULL)`}, nil},
		{"多列共用版本", []string{`CREATE TABLE a (email_cipher bytea, phone_cipher bytea, pii_key_version integer)`}, nil},
		{"哈希和摘要", []string{`CREATE TABLE a (password_hash text, token_hash bytea, api_key_hmac bytea)`}, nil},
		{"凭据的元数据", []string{`CREATE TABLE a (active_credential bigint, secret_rotated_at timestamptz, has_password boolean)`}, nil},
		{"凭据以外的键", []string{`CREATE TABLE a (product_key text, timer_key text, object_key text, chain_pem text)`}, nil},
		{"明文文本", []string{`CREATE TABLE a (id uuid, client_secret text NOT NULL DEFAULT '')`}, []string{"demo.a.client_secret"}},
		{"明文数组与 JSON", []string{`CREATE TABLE a (tokens text[], credentials jsonb)`}, []string{"a.credentials", "a.tokens"}},
		{"定长类型", []string{`CREATE TABLE a (api_key varchar(64), "Access_Key" character varying(64))`}, []string{"a.access_key", "a.api_key"}},
		{"带模式的类型与自定义类型", []string{`CREATE TABLE a (secret pg_catalog.text, token app.opaque)`}, []string{"a.secret", "a.token"}},
		{"未命名为密文的字节", []string{`CREATE TABLE a (private_key bytea, key_version integer)`}, []string{"a.private_key"}},
		{
			"其他凭据名称",
			[]string{`CREATE TABLE a (ca_key bytea, key_pem text, passphrase text, auth_key text, encryption_key bytea, apikey text)`},
			[]string{"a.apikey", "a.auth_key", "a.ca_key", "a.encryption_key", "a.key_pem", "a.passphrase"},
		},
		{"标签不能代替哈希", []string{`CREATE TABLE a (secret_tag text)`}, []string{"a.secret_tag"}},
		{"其他服务的登记不适用", []string{`CREATE TABLE iam_user (password_history text[])`}, []string{"demo.iam_user.password_history"}},
		{"缺少版本", []string{`CREATE TABLE a (body_cipher bytea)`}, []string{"a.body_cipher 所在的表没有 key_version"}},
		{"密文类型", []string{`CREATE TABLE a (body_cipher text, key_version integer)`}, []string{"类型须为 bytea，实际为 text"}},
		{"后续迁移加列", []string{`CREATE TABLE a (id uuid)`, "ALTER TABLE a\n ADD COLUMN IF NOT EXISTS password text,\n ADD note text"}, []string{"2.sql: demo.a.password"}},
		{"后续迁移补版本", []string{`CREATE TABLE a (x_cipher bytea)`, `ALTER TABLE a ADD COLUMN key_version integer`}, nil},
		{"密文改为文本", []string{`CREATE TABLE a (x_cipher bytea, key_version integer)`, `ALTER TABLE a ALTER COLUMN x_cipher TYPE text USING encode(x_cipher, 'hex')`}, []string{"2.sql: demo.a.x_cipher 是密文列"}},
		{"文本改为密文", []string{`CREATE TABLE a (x_cipher text, key_version integer)`, `ALTER TABLE a ALTER x_cipher SET DATA TYPE bytea USING x_cipher::bytea`}, nil},
		{"改名为明文", []string{`CREATE TABLE a (note text)`, `ALTER TABLE a RENAME COLUMN note TO secret`}, []string{"2.sql: demo.a.secret"}},
		{"删除列和表", []string{`CREATE TABLE a (secret text); CREATE TABLE b (token text)`, `ALTER TABLE a DROP COLUMN secret; DROP TABLE IF EXISTS public.b CASCADE`}, nil},
		{"表改名", []string{`CREATE TABLE a (secret text)`, `ALTER TABLE a RENAME TO c`}, []string{"c.secret"}},
		{"带模式与引号", []string{`CREATE UNLOGGED TABLE IF NOT EXISTS "app"."a" (secret text)`}, []string{"a.secret"}},
		{"外部表与临时表", []string{`CREATE FOREIGN TABLE a (secret text) SERVER s; CREATE GLOBAL TEMPORARY TABLE b (token text)`}, []string{"a.secret", "b.token"}},
		{"分区沿用父表的列", []string{`CREATE TABLE a (secret text) PARTITION BY RANGE (id); CREATE TABLE a_1 PARTITION OF a DEFAULT`}, []string{"a.secret"}},
		{
			"注释、字符串与约束不影响切分",
			[]string{"CREATE TABLE a (\n id uuid, -- secret text, )\n /* token text; */ kind text DEFAULT 'a;(b', mark text DEFAULT E'\\';(',\n" +
				" amount numeric(10, 2), CONSTRAINT ck_secret CHECK (kind IN ('x', 'y')),\n psk text\n) PARTITION BY RANGE (id)"},
			[]string{"a.psk"},
		},
		{"函数体不解析", []string{`DO $$ BEGIN CREATE TABLE a (secret text); END $$`}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := schema{}
			for i, up := range tc.ups {
				if err := s.apply(string(rune('1'+i))+".sql", up); err != nil {
					t.Fatal(err)
				}
			}
			got := s.check("demo")
			if len(got) != len(tc.want) {
				t.Fatalf("得到 %v，期望 %q", got, tc.want)
			}
			for i, want := range tc.want {
				if !strings.Contains(got[i].Error(), want) {
					t.Errorf("得到 %v，期望包含 %q", got[i], want)
				}
			}
		})
	}
}

func TestSecretColumnsRegistered(t *testing.T) {
	s := schema{}
	if err := s.apply("1.sql", `CREATE TABLE iam_user (password_history text[])`); err != nil {
		t.Fatal(err)
	}
	if got := s.check("iam"); len(got) != 0 {
		t.Fatalf("已登记的列不应报告 %v", got)
	}
}

// 无法确定列的写法必须报错，否则会被当作没有敏感字段。
func TestSecretColumnsUnsupported(t *testing.T) {
	for _, tc := range []struct{ name, sql, want string }{
		{"由查询建表", `CREATE TABLE a AS SELECT secret FROM b`, "逐列写明"},
		{"由查询建表并命名列", `CREATE TABLE a (secret) AS SELECT x FROM b`, "写明列名和类型"},
		{"复制表结构", `CREATE TABLE a (LIKE b INCLUDING ALL)`, "写明列名和类型"},
		{"带标签的美元引用", `DO $body$ BEGIN END $body$; CREATE TABLE a (secret text)`, "美元引用"},
		{"引号不成对", `CREATE TABLE a (note text DEFAULT 'x); CREATE TABLE b (secret text)`, "不成对的引号"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := schema{}.apply("1.sql", tc.sql)
			if err == nil || !strings.HasPrefix(err.Error(), "1.sql: ") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("得到 %v，期望包含 %q", err, tc.want)
			}
		})
	}
}
