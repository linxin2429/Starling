package oss

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestTenantPrefix(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		tenant   uuid.UUID
		segments []string
		valid    bool
	}{
		{"单段", testTenant, []string{"device"}, true},
		{"嵌套", testTenant, []string{"data", "aggregate-stage", "part_1.v1"}, true},
		{"零租户", uuid.Nil, []string{"device"}, false},
		{"无段", testTenant, nil, false},
		{"空段", testTenant, []string{"device", ""}, false},
		{"段过多", testTenant, []string{"device", "a", "b", "c"}, false},
		{"段过长", testTenant, []string{strings.Repeat("a", 256)}, false},
		{"路径跳转", testTenant, []string{"device", "..", "data"}, false},
		{"相邻点", testTenant, []string{"de..vice"}, false},
		{"当前目录", testTenant, []string{"."}, false},
		{"分隔符", testTenant, []string{"device/files"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, err := TenantPrefix(tc.tenant, tc.segments...)
			if !tc.valid {
				require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				require.Empty(t, p.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, testTenant.String()+"/"+strings.Join(tc.segments, "/")+"/", p.String())
			require.Equal(t, testTenant, p.Tenant())
			require.Equal(t, testTenant.String()+"/[REDACTED]", p.LogValue().String())
		})
	}
}

func FuzzTenantPrefix(f *testing.F) {
	for _, seed := range []string{"device/files", "alarm", "data/export/01", "..", ".", "a..b", "a//b", "a/b/c/d", ""} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		parts := strings.SplitN(raw, "/", 4)
		p, err := TenantPrefix(testTenant, parts...)
		if err != nil {
			require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			require.Zero(t, p)
			return
		}
		require.Equal(t, testTenant.String()+"/"+raw+"/", p.String())
		require.LessOrEqual(t, len(parts), 3)
		require.NotContains(t, raw, "..")
		k, err := CheckTenantKey(testTenant, p.String()+"object")
		require.NoError(t, err)
		require.Equal(t, testTenant.String()+"/"+raw+"/object", k.String())
	})
}

func TestPurgeCheckBeforeRequest(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, fake := newTestBucket(t, nil, nil)
	p, err := TenantPrefix(testTenant, "device")
	require.NoError(t, err)
	_, _, err = b.ListPrefix(ctx, Prefix{}, "", 1)
	require.Error(t, err)
	require.Error(t, b.AbortUploads(ctx, Prefix{}))
	for _, limit := range []int32{-1, 0, 1001} {
		_, _, err = b.ListPrefix(ctx, p, "", limit)
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}

	valid := mustKey(t, "a")
	other, err := TenantKey(idgen.New(), "device", "x")
	require.NoError(t, err)
	for _, tc := range []struct {
		tenant uuid.UUID
		keys   []Key
		code   errorx.Code
	}{
		{testTenant, nil, errorx.CodeInvalidArgument},
		{testTenant, make([]Key, 1001), errorx.CodeInvalidArgument},
		{testTenant, []Key{valid, {}}, errorx.CodeInvalidArgument},
		{testTenant, []Key{valid, other}, errorx.CodePermissionDenied},
		{uuid.Nil, []Key{valid}, errorx.CodeInvalidArgument},
	} {
		err = b.DeleteObjects(ctx, tc.tenant, tc.keys)
		require.Equal(t, tc.code, errorx.CodeOf(err))
	}
	require.Empty(t, fake.requests, "非法请求必须在发送前整批拒绝")
}

func purgeBucket(t *testing.T, fn http.HandlerFunc) *Bucket {
	t.Helper()
	server := httptest.NewServer(fn)
	t.Cleanup(server.Close)
	c := validConfig()
	c.Endpoint = server.URL
	c.MaxAttempts = 1
	client, err := Open(c, Deps{})
	require.NoError(t, err)
	b, err := client.Bucket("iot-exports")
	require.NoError(t, err)
	return b
}

func TestPurgeRejectsInvalidResponses(t *testing.T) {
	t.Parallel()
	p, err := TenantPrefix(testTenant, "device")
	require.NoError(t, err)
	for _, tc := range []struct{ name, body string }{
		{"空响应", ""},
		{"HTML", "<html><body>gateway error</body></html>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := purgeBucket(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, tc.body)
			})
			ctx := t.Context()
			keys, next, err := b.ListPrefix(ctx, p, "", 1)
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "ListPrefix")
			assert.Nil(t, keys)
			assert.Empty(t, next)
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(b.AbortUploads(ctx, p)), "AbortUploads")
			k := mustKey(t, "x")
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(b.AbortMultipartUpload(ctx, k, "id")), "AbortMultipartUpload")
			err = b.DeleteObjects(ctx, testTenant, []Key{k})
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "DeleteObjects")
		})
	}
}

func objectPage(prefix string, count int, truncated bool, rows string) string {
	return fmt.Sprintf(`<ListBucketResult><Name>iot-exports</Name><Prefix>%s</Prefix>
<KeyCount>%d</KeyCount><IsTruncated>%t</IsTruncated>%s</ListBucketResult>`, prefix, count, truncated, rows)
}

func TestListPrefix(t *testing.T) {
	t.Parallel()
	p, err := TenantPrefix(testTenant, "device")
	require.NoError(t, err)
	first := mustKey(t, "a")
	token := "P+/=="
	b := purgeBucket(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, p.String(), q.Get("prefix"))
		assert.Equal(t, "2", q.Get("list-type"))
		assert.False(t, q.Has("delimiter"))
		if q.Has("continuation-token") {
			assert.Equal(t, token, q.Get("continuation-token"))
			assert.Equal(t, "1000", q.Get("max-keys"))
			_, _ = io.WriteString(w, objectPage(p.String(), 0, false, ""))
			return
		}
		assert.Equal(t, "1", q.Get("max-keys"))
		rows := fmt.Sprintf(`<Contents><Key>%s</Key></Contents>
<NextContinuationToken>%s</NextContinuationToken>`, first.String(), token)
		_, _ = io.WriteString(w, objectPage(p.String(), 1, true, rows))
	})
	keys, next, err := b.ListPrefix(t.Context(), p, "", 1)
	require.NoError(t, err)
	require.Equal(t, []Key{first}, keys)
	require.Equal(t, token, next)
	keys, next, err = b.ListPrefix(t.Context(), p, next, 1000)
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, next)
}

func TestListPrefixRejectsUnexpectedResults(t *testing.T) {
	t.Parallel()
	p, err := TenantPrefix(testTenant, "device")
	require.NoError(t, err)
	row := func(key string) string { return "<Contents><Key>" + key + "</Key></Contents>" }
	ok := row(p.String() + "kept")
	page := func(count int, truncated bool, rows string) string {
		return objectPage(p.String(), count, truncated, rows)
	}
	nextToken := "<NextContinuationToken>more</NextContinuationToken>"
	for _, tc := range []struct {
		name, xml string
		status    int
		code      errorx.Code
	}{
		{"缺少分页标志", strings.Replace(page(0, false, ""), "<IsTruncated>false</IsTruncated>", "", 1), 200, errorx.CodeInternal},
		{"缺少对象数", strings.Replace(page(0, false, ""), "<KeyCount>0</KeyCount>", "", 1), 200, errorx.CodeInternal},
		{"桶名不符", strings.Replace(page(0, false, ""), "iot-exports", "iot-files", 1), 200, errorx.CodeInternal},
		{"前缀不符", objectPage(p.String()+"other/", 0, false, ""), 200, errorx.CodeInternal},
		{"数量不符", page(1, false, ""), 200, errorx.CodeInternal},
		{"其他租户", page(2, false, ok+row(idgen.NewString()+"/device/kept")), 200, errorx.CodePermissionDenied},
		{"同租户相邻目录", page(2, false, ok+row(testTenant.String()+"/device2/file")), 200, errorx.CodeInternal},
		{"非法键", page(1, false, row(p.String()+"../file")), 200, errorx.CodeInvalidArgument},
		{"目录未展开", page(0, false, "<CommonPrefixes><Prefix>dir/</Prefix></CommonPrefixes>"), 200, errorx.CodeInternal},
		{"超出单页上限", page(3, false, ok+ok+ok), 200, errorx.CodeInternal},
		{"空页仍有后页", page(0, true, nextToken), 200, errorx.CodeInternal},
		{"末页含续页令牌", page(0, false, nextToken), 200, errorx.CodeInternal},
		{"无续页令牌", page(1, true, ok), 200, errorx.CodeInternal},
		{"相同令牌", page(1, true, ok+"<NextContinuationToken>token</NextContinuationToken>"), 200, errorx.CodeInternal},
		{"服务失败", "", 503, errorx.CodeUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := purgeBucket(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.xml)
			})
			keys, next, err := b.ListPrefix(t.Context(), p, "token", 2)
			require.Equal(t, tc.code, errorx.CodeOf(err))
			require.Nil(t, keys)
			require.Empty(t, next)
		})
	}
}

func TestDeleteObjects(t *testing.T) {
	t.Parallel()
	keys := []Key{mustKey(t, "first"), mustKey(t, "secret")}
	deleted := func(k Key) string { return "<Deleted><Key>" + k.String() + "</Key></Deleted>" }
	first, second := deleted(keys[0]), deleted(keys[1])
	for _, tc := range []struct {
		name, xml string
		status    int
		code      errorx.Code
		failed    string
	}{
		{"乱序确认", second + first, 200, errorx.CodeOK, ""},
		{"没有确认", "", 200, errorx.CodeInternal, ""},
		{"遗漏确认", first, 200, errorx.CodeInternal, ""},
		{"多余确认", first + second + second, 200, errorx.CodeInternal, ""},
		{"确认缺键", first + "<Deleted/>", 200, errorx.CodeInternal, ""},
		{"重复确认", first + first, 200, errorx.CodeInternal, ""},
		{"错误确认", first + deleted(mustKey(t, "wrong")), 200, errorx.CodeInternal, ""},
		{"部分失败", first + "<Error><Key>" + keys[1].String() + `</Key>
<Code>AccessDenied</Code><Message>secret</Message></Error>`, 200, errorx.CodeInternal, "1"},
		{"请求失败", "", 503, errorx.CodeUnavailable, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := purgeBucket(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.True(t, r.URL.Query().Has("delete"))
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.NotContains(t, string(body), "<Quiet>true</Quiet>")
				for _, k := range keys {
					assert.Contains(t, string(body), "<Key>"+k.String()+"</Key>")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, "<DeleteResult>"+tc.xml+"</DeleteResult>")
			})
			err := b.DeleteObjects(t.Context(), testTenant, keys)
			require.Equal(t, tc.code, errorx.CodeOf(err))
			if tc.code == errorx.CodeInternal {
				require.Equal(t, tc.failed, errorx.From(err).Metadata()["failed_count"])
				require.NotContains(t, err.Error(), "secret")
			}
		})
	}
}

func uploadPage(prefix string, truncated bool, rows string) string {
	return fmt.Sprintf(`<ListMultipartUploadsResult><Bucket>iot-exports</Bucket><Prefix>%s</Prefix>
<IsTruncated>%t</IsTruncated>%s</ListMultipartUploadsResult>`, prefix, truncated, rows)
}

func TestAbortUploads(t *testing.T) {
	t.Parallel()
	p, err := TenantPrefix(testTenant, "device")
	require.NoError(t, err)
	var lists, aborts atomic.Int32
	b := purgeBucket(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method == http.MethodDelete {
			n := aborts.Add(1)
			assert.Equal(t, "/iot-exports/"+p.String()+"x", r.URL.Path)
			assert.Equal(t, fmt.Sprint(n), q.Get("uploadId"))
			if n == 1 {
				w.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprintf(w, notFoundXML, "NoSuchUpload")
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
			return
		}
		n := lists.Add(1)
		assert.True(t, q.Has("uploads"))
		assert.False(t, q.Has("key-marker"))
		assert.Equal(t, p.String(), q.Get("prefix"))
		assert.Equal(t, "1000", q.Get("max-uploads"))
		row := fmt.Sprintf("<Upload><Key>%sx</Key><UploadId>%d</UploadId></Upload>", p.String(), n)
		_, _ = io.WriteString(w, uploadPage(p.String(), n == 1, row))
	})
	require.NoError(t, b.AbortUploads(t.Context(), p))
	require.EqualValues(t, 2, aborts.Load(), "一个分片上传已由其他进程中止时继续下一页")
}

func TestAbortUploadsFailure(t *testing.T) {
	t.Parallel()
	p, err := TenantPrefix(testTenant, "device")
	require.NoError(t, err)
	upload := func(s string) string { return "<Upload><Key>" + s + "</Key><UploadId>a</UploadId></Upload>" }
	row := upload(p.String() + "file")
	page := func(rows string) string { return uploadPage(p.String(), false, rows) }
	for _, tc := range []struct {
		name, xml   string
		status      int
		abortStatus int
		code        errorx.Code
	}{
		{"无上传", page(""), 200, 0, errorx.CodeOK},
		{"列举失败", "", 503, 0, errorx.CodeUnavailable},
		{"缺少分页标志", strings.Replace(page(row), "<IsTruncated>false</IsTruncated>", "", 1), 200, 0, errorx.CodeInternal},
		{"桶名不符", strings.Replace(page(row), "iot-exports", "iot-files", 1), 200, 0, errorx.CodeInternal},
		{"前缀不符", uploadPage(p.String()+"other/", false, row), 200, 0, errorx.CodeInternal},
		{"目录未展开", page("<CommonPrefixes><Prefix>dir/</Prefix></CommonPrefixes>"), 200, 0, errorx.CodeInternal},
		{"空页不推进", uploadPage(p.String(), true, ""), 200, 0, errorx.CodeInternal},
		{"末页含下一键", page("<NextKeyMarker>x</NextKeyMarker>"), 200, 0, errorx.CodeInternal},
		{"末页含下一上传标识", page("<NextUploadIdMarker>x</NextUploadIdMarker>"), 200, 0, errorx.CodeInternal},
		{"相同的未完成上传", uploadPage(p.String(), true, row), 200, 204, errorx.CodeUnavailable},
		{"其他目录", page(upload(testTenant.String() + "/alarm/x")), 200, 0, errorx.CodeInternal},
		{"缺失上传标识", page("<Upload><Key>" + p.String() + "x</Key></Upload>"), 200, 0, errorx.CodeInternal},
		{"中止失败", page(row), 200, 503, errorx.CodeUnavailable},
		{"中止应答异常", page(row), 200, 200, errorx.CodeInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var count atomic.Int32
			b := purgeBucket(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					if tc.abortStatus == 0 {
						t.Error("不应发起删除")
						return
					}
					w.WriteHeader(tc.abortStatus)
					return
				}
				if count.Add(1) > 2 {
					t.Error("不应无限重试")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.xml)
			})
			err := b.AbortUploads(t.Context(), p)
			require.Equal(t, tc.code, errorx.CodeOf(err))
		})
	}
}
