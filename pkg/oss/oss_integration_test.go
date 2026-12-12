//go:build integration

package oss_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/oss"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
)

const testBucket = "iot-exports"

var swfs *pkgtestutil.SeaweedFS

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	swfs, err = pkgtestutil.StartSeaweedFS(ctx, testBucket)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// 生命周期用例的 bucket 在启动后创建：业务身份对它没有权限，只有 admin 可访问
	if err := swfs.CreateBucket(ctx, lifecycleBucket); err != nil {
		fmt.Fprintln(os.Stderr, err)
		_ = swfs.Terminate(ctx)
		os.Exit(1)
	}
	code := m.Run()
	_ = swfs.Terminate(ctx)
	os.Exit(code)
}

// newBucket 以业务身份（按 bucket 授权的读、写、列举、打标签）打开一个新客户端，模拟独立的进程。
func newBucket(t *testing.T) (*oss.Bucket, *prometheus.Registry) {
	t.Helper()
	cfg := oss.DefaultConfig()
	cfg.Endpoint = swfs.Endpoint
	cfg.AccessKey, cfg.SecretKey = swfs.AppAccessKey, swfs.AppSecretKey
	reg := prometheus.NewRegistry()
	c, err := oss.Open(cfg, oss.Deps{Registerer: reg})
	require.NoError(t, err)
	b, err := c.Bucket(testBucket)
	require.NoError(t, err)
	return b, reg
}

func newKey(t *testing.T, tenant uuid.UUID, segments ...string) oss.Key {
	t.Helper()
	k, err := oss.TenantKey(tenant, append([]string{"device", "uploads"}, segments...)...)
	require.NoError(t, err)
	return k
}

// send 按预签名结果发送请求；override 覆盖或删除（值为空）头。
func send(ctx context.Context, t *testing.T, p oss.PresignedRequest, body []byte, override map[string]string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, p.Method, p.URL, bytes.NewReader(body))
	require.NoError(t, err)
	for k, v := range p.Headers {
		if k != "Content-Length" { // 由 body 决定
			req.Header.Set(k, v)
		}
	}
	for k, v := range override {
		if v == "" {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	return resp.StatusCode
}

func TestPresignPut(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, _ := newBucket(t)
	tenant := uuid.New()
	body := []byte("deviceName,description\nd-0001,first\n")
	sign := func(key oss.Key) oss.PresignedRequest {
		p, err := b.PresignPut(ctx, key, oss.PutURLOptions{
			ContentLength: int64(len(body)), ContentType: "text/csv",
			Metadata: map[string]string{"creator": "user:alice"}, Expires: 15 * time.Minute,
		})
		require.NoError(t, err)
		assert.Equal(t, http.MethodPut, p.Method)
		assert.Equal(t, strconv.Itoa(len(body)), p.Headers["Content-Length"])
		assert.Equal(t, "text/csv", p.Headers["Content-Type"])
		assert.Equal(t, "user:alice", p.Headers["X-Amz-Meta-Creator"])
		return p
	}

	tests := []struct {
		name     string
		body     []byte
		override map[string]string
	}{
		{name: "内容比签入的长度多", body: append(bytes.Clone(body), 'x')},
		{name: "内容比签入的长度少", body: body[:len(body)-1]},
		{name: "缺少 creator", body: body, override: map[string]string{"X-Amz-Meta-Creator": ""}},
		{name: "改动 creator", body: body, override: map[string]string{"X-Amz-Meta-Creator": "user:mallory"}},
		{name: "改动 Content-Type", body: body, override: map[string]string{"Content-Type": "text/plain"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := newKey(t, tenant, uuid.NewString()+".csv")
			status := send(ctx, t, sign(key), tt.body, tt.override)
			assert.Equal(t, http.StatusForbidden, status, "签名不符必须被拒绝")
			_, err := b.Head(ctx, key)
			require.ErrorIs(t, err, oss.ErrNotFound, "被拒绝的上传不留下对象")
		})
	}

	t.Run("按签入的头上传", func(t *testing.T) {
		key := newKey(t, tenant, uuid.NewString()+".csv")
		require.Equal(t, http.StatusOK, send(ctx, t, sign(key), body, nil))
		info, err := b.Head(ctx, key)
		require.NoError(t, err)
		assert.Equal(t, int64(len(body)), info.Size)
		assert.Equal(t, "text/csv", info.ContentType)
		assert.Equal(t, "user:alice", info.Metadata["creator"], "签入的 creator 在 HEAD 中可读")
		assert.NotEmpty(t, info.ETag)
		assert.False(t, info.LastModified.IsZero())
	})
}

func TestPresignGet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, _ := newBucket(t)
	key := newKey(t, uuid.New(), "result.csv")
	require.NoError(t, b.Put(ctx, key, []byte("a,b\n"), "text/csv"))
	p, err := b.PresignGet(ctx, key, time.Minute)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, p.Method, p.URL, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "a,b\n", string(got))
}

func TestTenantPrefix(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, _ := newBucket(t)
	tenantA, tenantB := uuid.New(), uuid.New()
	keyA := newKey(t, tenantA, "a.csv")
	require.NoError(t, b.Put(ctx, keyA, []byte("secret of A"), "text/csv"))

	// 任务行中保存的键在使用前按调用方租户校验：他租户的键不能用于读取或签发
	_, err := oss.CheckTenantKey(tenantB, keyA.String())
	require.True(t, errorx.IsReason(err, errorx.ReasonTenantMismatch))
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	same, err := oss.CheckTenantKey(tenantA, keyA.String())
	require.NoError(t, err)
	got, err := b.Get(ctx, same, 1024)
	require.NoError(t, err)
	assert.Equal(t, "secret of A", string(got))

	// 不能借相对路径段跳出租户前缀
	_, err = oss.CheckTenantKey(tenantA, tenantA.String()+"/../"+tenantB.String()+"/a.csv")
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestGetMaxBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, reg := newBucket(t)
	key := newKey(t, uuid.New(), "big.csv")
	data := bytes.Repeat([]byte("x"), 1000)
	require.NoError(t, b.Put(ctx, key, data, ""))

	got, err := b.Get(ctx, key, 1000)
	require.NoError(t, err, "恰好等于上限可以读取")
	assert.Equal(t, data, got)

	got, err = b.Get(ctx, key, 999)
	require.ErrorIs(t, err, oss.ErrTooLarge)
	assert.Nil(t, got)
	assert.Equal(t, errorx.CodeFailedPrecondition, errorx.CodeOf(err))

	_, err = b.Get(ctx, newKey(t, uuid.New(), "missing.csv"), 10)
	require.ErrorIs(t, err, oss.ErrNotFound)
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))

	require.NoError(t, b.Delete(ctx, key))
	require.NoError(t, b.Delete(ctx, key), "删除不存在的对象同样成功")
	_, err = b.Head(ctx, key)
	require.ErrorIs(t, err, oss.ErrNotFound)

	assert.InDelta(t, 1, requests(t, reg, "get", "ok"), 0)
	assert.InDelta(t, 1, requests(t, reg, "get", "error"), 0, "超过上限计为错误")
	assert.InDelta(t, 1, requests(t, reg, "get", "not_found"), 0)
	assert.InDelta(t, 1, requests(t, reg, "head", "not_found"), 0)
}

// requests 返回 iot_oss_requests_total{op,result} 的当前值（序列不存在时为 0）。
func requests(t *testing.T, reg *prometheus.Registry, op, result string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	v := 0.0
	for _, mf := range mfs {
		if mf.GetName() != "iot_oss_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["op"] == op && labels["result"] == result {
				v = m.GetCounter().GetValue()
			}
		}
	}
	return v
}

func TestMultipartResumeAcrossClients(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key, err := oss.TenantKey(uuid.New(), "device", "exports", uuid.NewString(), "devices.csv")
	require.NoError(t, err)
	part1 := bytes.Repeat([]byte("a"), 5<<20) // 非最后一片至少 5 MiB
	part2 := []byte("tail\n")

	// 检查点只以 JSON 在「进程」之间传递，覆盖 upload_id 与 Part（含带引号的 ETag）的持久化格式
	type checkpoint struct {
		UploadID string     `json:"uploadId"`
		Parts    []oss.Part `json:"parts"`
	}
	save := func(cp checkpoint) []byte {
		raw, err := json.Marshal(cp)
		require.NoError(t, err)
		return raw
	}
	load := func(raw []byte) checkpoint {
		var cp checkpoint
		require.NoError(t, json.Unmarshal(raw, &cp))
		return cp
	}

	// 第一个「进程」：开始分片上传并上传第 1 片，把 upload_id 与 Part 写入检查点
	b1, _ := newBucket(t)
	uploadID, err := b1.CreateMultipartUpload(ctx, key, "text/csv")
	require.NoError(t, err)
	p1, err := b1.UploadPart(ctx, key, uploadID, 1, part1)
	require.NoError(t, err)
	saved := save(checkpoint{UploadID: uploadID, Parts: []oss.Part{p1}})

	// 第二个「进程」：从检查点恢复，重做第 1 步（同一分片号覆盖，结果相同），再上传第 2 片
	cp := load(saved)
	b2, _ := newBucket(t)
	p1again, err := b2.UploadPart(ctx, key, cp.UploadID, 1, part1)
	require.NoError(t, err)
	assert.Equal(t, cp.Parts[0].ETag, p1again.ETag, "同一内容的分片 ETag 相同，检查点中的 ETag 原样还原")
	p2, err := b2.UploadPart(ctx, key, cp.UploadID, 2, part2)
	require.NoError(t, err)
	cp.Parts = append(cp.Parts, p2)
	saved = save(cp)

	// 第三个「进程」：从检查点恢复并完成
	cp = load(saved)
	b3, _ := newBucket(t)
	require.NoError(t, b3.CompleteMultipartUpload(ctx, key, cp.UploadID, cp.Parts))
	info, err := b3.Head(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, int64(len(part1)+len(part2)), info.Size)
	assert.Equal(t, "text/csv", info.ContentType)
	got, err := b3.Get(ctx, key, info.Size)
	require.NoError(t, err)
	assert.Equal(t, append(bytes.Clone(part1), part2...), got)

	// 重做「完成」：S3 允许成功或 NoSuchUpload（SeaweedFS 返回成功），两者都不改变对象
	err = b3.CompleteMultipartUpload(ctx, key, cp.UploadID, cp.Parts)
	if err != nil {
		require.ErrorIs(t, err, oss.ErrNotFound)
	}
	again, err := b3.Head(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, info.Size, again.Size)
}

func TestMultipartAbort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key := newKey(t, uuid.New(), "aborted.csv")
	b1, _ := newBucket(t)
	uploadID, err := b1.CreateMultipartUpload(ctx, key, "")
	require.NoError(t, err)
	p1, err := b1.UploadPart(ctx, key, uploadID, 1, []byte("part"))
	require.NoError(t, err)

	b2, _ := newBucket(t)
	require.NoError(t, b2.AbortMultipartUpload(ctx, key, uploadID), "在另一个客户端上按 upload_id 中止")
	_, err = b2.UploadPart(ctx, key, uploadID, 2, []byte("more"))
	require.ErrorIs(t, err, oss.ErrNotFound, "中止后不能继续上传")
	err = b2.CompleteMultipartUpload(ctx, key, uploadID, []oss.Part{p1})
	require.ErrorIs(t, err, oss.ErrNotFound, "中止后不能完成")
	_, err = b2.Head(ctx, key)
	require.ErrorIs(t, err, oss.ErrNotFound, "中止后没有对象")
}

func TestChecker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, _ := newBucket(t)
	require.NoError(t, b.Checker().Check(ctx))
	assert.Equal(t, "s3:"+testBucket, b.Checker().Name())

	cfg := oss.DefaultConfig()
	cfg.Endpoint = swfs.Endpoint
	cfg.AccessKey, cfg.SecretKey = swfs.AppAccessKey, "wrong-secret-key"
	c, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	bad, err := c.Bucket(testBucket)
	require.NoError(t, err)
	err = bad.Checker().Check(ctx)
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "凭据错误是部署问题")

	// bucket 不存在（HeadBucket 只有 404，没有错误码）同样是部署问题，不是 NOT_FOUND
	cfg.AccessKey, cfg.SecretKey = swfs.AdminAccessKey, swfs.AdminSecretKey
	admin, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	missing, err := admin.Bucket("iot-missing")
	require.NoError(t, err)
	err = missing.Checker().Check(ctx)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	require.NotErrorIs(t, err, oss.ErrNotFound)

	// 业务身份按 bucket 授权（同 deploy/seaweedfs/start.sh）：未授权的 bucket 不可访问
	cfg.AccessKey, cfg.SecretKey = swfs.AppAccessKey, swfs.AppSecretKey
	app, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	other, err := app.Bucket(lifecycleBucket)
	require.NoError(t, err)
	_, err = other.Head(ctx, newKey(t, uuid.New(), "x.csv"))
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "无权访问的 bucket 返回 403")
}
