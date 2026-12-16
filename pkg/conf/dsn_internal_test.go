package conf

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDSNPassword(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		dsn     string
		want    string
		wantErr bool
	}{
		{name: "空串", dsn: ""},
		{name: "host:port", dsn: "localhost:6379"},
		{name: "URL 无口令", dsn: "postgres://device_app@pgbouncer:6432/iot_device?sslmode=require"},
		{name: "URL 无 userinfo", dsn: "nats://nats:4222"},
		{name: "NATS 令牌", dsn: "nats://dev%2Dtoken@nats:4222", want: "dev-token"},
		{name: "NATS 口令", dsn: "nats://usr:password@nats:4222", want: "password"},
		{name: "URL userinfo 口令", dsn: "postgres://iot_app:dev-pg-app@postgres:5432/iot_device", want: "dev-pg-app"},
		{name: "URL 口令百分号转义", dsn: "postgres://u:p%40ss%2Fw0rd@h/db", want: "p@ss/w0rd"},
		{name: "URL 多主机", dsn: "postgres://u:pw1@h1:5432,h2:5432/db", want: "pw1"},
		{name: "URL 只有口令", dsn: "redis://:secret@valkey:6379/0", want: "secret"},
		{name: "URL 空口令", dsn: "redis://user:@valkey:6379"},
		{name: "URL 查询参数口令", dsn: "postgres://u@h/db?sslmode=disable&password=qp", want: "qp"},
		{name: "URL 同时含用户信息和参数口令", dsn: "postgres://u:p@h/db?password=dev-pg-app", wantErr: true},
		{name: "URL 重复参数口令", dsn: "postgres://h/db?password=a&password=dev-pg-app", wantErr: true},
		{name: "URL 密码加其他参数", dsn: "postgres://u:p@h/db?sslmode=require", want: "p"},
		{name: "URL 查询参数在片段之前", dsn: "postgres://u@h/db?password=qp#frag", want: "qp"},
		{name: "URL 片段中的伪参数不算", dsn: "postgres://u@h/db#?password=qp"},
		{name: "URL 无路径", dsn: "http://proxy:3128"},
		{name: "URL 转义非法", dsn: "postgres://u:%zz@h/db", wantErr: true},
		{name: "URL 查询非法", dsn: "postgres://u@h/db?password=%zz", wantErr: true},
		{name: "键值对口令", dsn: "host=pg user=app password=dev-pg-app dbname=iot", want: "dev-pg-app"},
		{name: "键值对内嵌 URL", dsn: "host=pg password='dev-://app'", want: "dev-://app"},
		{name: "键值对重复口令", dsn: "host=pg password=a password=dev-pg-app", wantErr: true},
		{name: "键值对等号两侧空白", dsn: "host = pg password =  pw  dbname=iot", want: "pw"},
		{name: "键值对单引号与转义", dsn: `host=pg password='a b\'c\\d' dbname=iot`, want: `a b'c\d`},
		{name: "键值对无引号转义", dsn: `password=a\ b`, want: "a b"},
		{name: "键值对无口令", dsn: "host=pg user=app dbname=iot sslmode=require"},
		{name: "键值对空值", dsn: "host= password="},
		{name: "键值对缺少等号", dsn: "host=pg user", wantErr: true},
		{name: "键值对键为空", dsn: "=x", wantErr: true},
		{name: "键值对引号未闭合", dsn: "password='abc", wantErr: true},
		{name: "键值对末尾反斜杠", dsn: `password=abc\`, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := dsnPassword(tt.dsn)
			if tt.wantErr {
				require.ErrorIs(t, err, errDSNMalformed)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// FuzzDSNPassword 保证任意输入都不会 panic，且错误信息不回显连接串（CFG-51）。
func FuzzDSNPassword(f *testing.F) {
	for _, seed := range []string{
		"postgres://u:p@h/db?password=x", "host=pg password='a\\'b'", "redis://:@h", "a=b c", "x://@@/?#", `p='\`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, dsn string) {
		_, err := dsnPassword(dsn)
		if err != nil && len(dsn) > 8 && strings.Contains(err.Error(), dsn) {
			t.Fatalf("错误信息回显了连接串")
		}
	})
}
