//go:build integration

package oss_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/testutil"
)

type s3Deployment struct {
	*testutil.SeaweedFS
	secrets map[string]string
}

// startDeployment 直接用 Compose 的启动脚本生成前缀策略，防止测试与部署各维护一份授权。
func startDeployment(ctx context.Context) (*s3Deployment, error) {
	const script = "/etc/iot/seaweedfs/start.sh"
	secrets := map[string]string{}
	for _, name := range []string{"ADMIN", "APP", "DEVICE", "ALARM", "DATA_API", "DATA_WRITER", "IAM"} {
		secrets["IOT_S3_"+name+"_SECRET_KEY"] = rand.Text()
	}
	secrets["IOT_S3_ADMIN_ACCESS_KEY"] = "admin"
	secrets["IOT_S3_DEVICE_ACCESS_KEY"] = "iot-device"
	secrets["IOT_S3_APP_ACCESS_KEY"] = "iot-app"
	ctr, err := testcontainers.Run(ctx, testutil.SeaweedFSImage,
		testcontainers.WithConfigModifier(func(c *container.Config) { c.Hostname = "seaweedfs" }),
		testcontainers.WithEnv(secrets),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath: "../../deploy/seaweedfs/start.sh", ContainerFilePath: script, FileMode: 0o644,
		}, testcontainers.ContainerFile{
			// 测试桶只写少量数据，默认每桶一次申请 7 个卷会耗尽小磁盘的可分配卷数。
			Reader:            strings.NewReader("[master.volume_growth]\ncopy_1 = 1\n"),
			ContainerFilePath: "/etc/seaweedfs/master.toml", FileMode: 0o644,
		}),
		testcontainers.WithEntrypoint("/bin/sh", script),
		testcontainers.WithExposedPorts(testutil.SeaweedFSS3Port),
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			wait.ForHTTP("/healthz").WithPort(testutil.SeaweedFSS3Port)),
	)
	if err != nil {
		if ctr != nil {
			_ = ctr.Terminate(context.WithoutCancel(ctx))
		}
		return nil, fmt.Errorf("启动 SeaweedFS: %w", err)
	}
	s := &s3Deployment{SeaweedFS: &testutil.SeaweedFS{
		Container: ctr, AdminAccessKey: "admin", AdminSecretKey: secrets["IOT_S3_ADMIN_SECRET_KEY"],
		AppAccessKey: "iot-app", AppSecretKey: secrets["IOT_S3_APP_SECRET_KEY"],
	}, secrets: secrets}
	s.Endpoint, err = ctr.PortEndpoint(ctx, testutil.SeaweedFSS3Port, "http")
	if err != nil {
		_ = s.Terminate(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("获取 SeaweedFS S3 端口: %w", err)
	}
	for _, name := range []string{testBucket, lifecycleBucket, "iot-exports", "iot-files", "iot-archive"} {
		if err := s.CreateBucket(ctx, name); err != nil {
			_ = s.Terminate(context.WithoutCancel(ctx))
			return nil, err
		}
	}
	return s, nil
}

func serviceBucket(t *testing.T, identity, name string) *oss.Bucket {
	t.Helper()
	cfg := oss.DefaultConfig()
	cfg.Endpoint = swfs.Endpoint
	cfg.AccessKey = identity
	svc := strings.ToUpper(strings.ReplaceAll(strings.TrimPrefix(identity, "iot-"), "-", "_"))
	cfg.SecretKey = swfs.secrets["IOT_S3_"+svc+"_SECRET_KEY"]
	c, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	b, err := c.Bucket(name)
	require.NoError(t, err)
	return b
}

func requireForbidden(t *testing.T, err error) {
	t.Helper()
	resp, ok := errors.AsType[*awshttp.ResponseError](err)
	require.True(t, ok, "必须收到对象存储的拒绝响应，实际错误 %v", err)
	require.Equal(t, http.StatusForbidden, resp.HTTPStatusCode())
}

// TestPurgeAccess 用实际 S3 身份验证按路径授权。前缀列举不赋予跨服务或整桶列举权。
func TestPurgeAccess(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		identity, bucket, dir, other string
	}{
		{"iot-device", "iot-exports", "device", "data"},
		{"iot-device", "iot-files", "device", "alarm"},
		{"iot-alarm", "iot-exports", "alarm", "device"},
		{"iot-iam", "iot-exports", "iam", "alarm"},
		{"iot-iam", "iot-archive", "iam", "device"},
		{"iot-data-api", "iot-exports", "data", "alarm"},
		{"iot-data-writer", "iot-exports", "data", "device"},
	} {
		t.Run(tc.identity+"/"+tc.bucket, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			b := serviceBucket(t, tc.identity, tc.bucket)
			tenant := idgen.New()
			prefix, err := oss.TenantPrefix(tenant, tc.dir)
			require.NoError(t, err)
			key, err := oss.TenantKey(tenant, tc.dir, "stage", "x")
			require.NoError(t, err)
			require.NoError(t, b.Put(ctx, key, []byte("x"), ""))
			_, err = b.Head(ctx, key)
			require.NoError(t, err)
			keys, token, err := b.ListPrefix(ctx, prefix, "", 1000)
			require.NoError(t, err)
			require.Empty(t, token)
			require.Equal(t, []oss.Key{key}, keys)
			require.NoError(t, b.DeleteObjects(ctx, tenant, keys))
			_, err = b.Head(ctx, key)
			require.ErrorIs(t, err, oss.ErrNotFound)
			require.NoError(t, b.AbortUploads(ctx, prefix))

			other, err := oss.TenantPrefix(tenant, tc.other)
			require.NoError(t, err)
			outside, err := oss.TenantKey(tenant, tc.other, "stage", "x")
			require.NoError(t, err)
			requireForbidden(t, b.Put(ctx, outside, []byte("x"), ""))
			requireForbidden(t, b.Delete(ctx, outside))
			_, _, err = b.ListPrefix(ctx, other, "", 1)
			requireForbidden(t, err)
			requireForbidden(t, b.AbortUploads(ctx, other))
			requireForbidden(t, b.Checker().Check(ctx))
		})
	}
}

func TestArchiveIsolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tenant := idgen.New()
	key, err := oss.TenantKey(tenant, "iam", "audit", "part")
	require.NoError(t, err)
	prefix, err := oss.TenantPrefix(tenant, "iam")
	require.NoError(t, err)
	iam := serviceBucket(t, "iot-iam", "iot-archive")
	require.NoError(t, iam.Put(ctx, key, []byte("x"), ""))
	app := serviceBucket(t, "iot-app", "iot-archive")
	_, err = app.Head(ctx, key)
	requireForbidden(t, err)
	requireForbidden(t, app.Put(ctx, key, []byte("y"), ""))
	requireForbidden(t, app.Delete(ctx, key))
	_, _, err = app.ListPrefix(ctx, prefix, "", 1)
	requireForbidden(t, err)
	_, err = iam.Head(ctx, key)
	require.NoError(t, err)
}

func TestPurgeListPages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b := serviceBucket(t, "iot-device", "iot-exports")
	tenant := idgen.New()
	prefix, err := oss.TenantPrefix(tenant, "device", "uploads")
	require.NoError(t, err)
	want := []oss.Key{newKey(t, tenant, "a"), newKey(t, tenant, "b"), newKey(t, tenant, "dir", "c")}
	sibling, err := oss.TenantKey(tenant, "device", "uploads2", "ignored")
	require.NoError(t, err)
	other := newKey(t, idgen.New(), "a")
	for _, k := range append(want, sibling, other) {
		require.NoError(t, b.Put(ctx, k, []byte("x"), ""))
	}
	first, token, err := b.ListPrefix(ctx, prefix, "", 2)
	require.NoError(t, err)
	require.NotEmpty(t, token)
	second, next, err := b.ListPrefix(ctx, prefix, token, 2)
	require.NoError(t, err)
	require.Empty(t, next)
	require.Equal(t, want, append(first, second...))
	// 首次清除后从头列举，避免将上一页的游标用于删除后的目录。
	require.NoError(t, b.DeleteObjects(ctx, tenant, first))
	rest, next, err := b.ListPrefix(ctx, prefix, "", 2)
	require.NoError(t, err)
	require.Empty(t, next)
	require.Equal(t, second, rest)
	require.NoError(t, b.DeleteObjects(ctx, tenant, rest))
	require.NoError(t, b.DeleteObjects(ctx, tenant, want), "重做相同删除")
	require.NoError(t, b.DeleteObjects(ctx, tenant, []oss.Key{want[0], want[0]}), "重复键也应逐项确认")
	empty, next, err := b.ListPrefix(ctx, prefix, "", 2)
	require.NoError(t, err)
	require.Empty(t, empty)
	require.Empty(t, next)
	for _, k := range []oss.Key{sibling, other} {
		_, err := b.Head(ctx, k)
		require.NoError(t, err)
	}
}

func TestPurgeDeletePartialFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	device := serviceBucket(t, "iot-device", "iot-exports")
	alarm := serviceBucket(t, "iot-alarm", "iot-exports")
	tenant := idgen.New()
	allowed := newKey(t, tenant, "allowed")
	denied, err := oss.TenantKey(tenant, "alarm", "kept")
	require.NoError(t, err)
	require.NoError(t, device.Put(ctx, allowed, []byte("x"), ""))
	require.NoError(t, alarm.Put(ctx, denied, []byte("x"), ""))
	err = device.DeleteObjects(ctx, tenant, []oss.Key{allowed, denied})
	require.Error(t, err)
	require.Equal(t, "1", errorx.From(err).Metadata()["failed_count"], "HTTP 200 响应中的逐项错误必须被识别")
	require.NotContains(t, err.Error(), denied.String())
	_, err = device.Head(ctx, allowed)
	require.ErrorIs(t, err, oss.ErrNotFound)
	_, err = alarm.Head(ctx, denied)
	require.NoError(t, err)
}

// TestPurgeAbortUploads 与生命周期测试串行运行，共用容器中修改上传时间的元数据文件。
func TestPurgeAbortUploads(t *testing.T) {
	ctx := t.Context()
	device := serviceBucket(t, "iot-device", "iot-exports")
	tenant := idgen.New()
	prefix, err := oss.TenantPrefix(tenant, "device", "uploads")
	require.NoError(t, err)
	target := newKey(t, tenant, "target")
	sibling, err := oss.TenantKey(tenant, "device", "uploads2", "kept")
	require.NoError(t, err)
	other := newKey(t, idgen.New(), "kept")
	start := func(k oss.Key) string {
		id, err := device.CreateMultipartUpload(ctx, k, "")
		require.NoError(t, err)
		_, err = device.UploadPart(ctx, k, id, 1, []byte("x"))
		require.NoError(t, err)
		return id
	}
	old, recent := start(target), start(target)
	keepSibling, keepOther := start(sibling), start(other)
	ageEntries(ctx, t, "/buckets/iot-exports/.uploads/"+old, 25*time.Hour)
	require.NoError(t, device.AbortUploads(ctx, prefix))
	require.NoError(t, device.AbortUploads(ctx, prefix), "重复清理空前缀应成功")
	for _, id := range []string{old, recent} {
		_, err = device.UploadPart(ctx, target, id, 2, []byte("x"))
		require.ErrorIs(t, err, oss.ErrNotFound, "中止全部未完成上传，不依赖生命周期任务")
	}
	for key, id := range map[oss.Key]string{sibling: keepSibling, other: keepOther} {
		_, err = device.UploadPart(ctx, key, id, 2, []byte("x"))
		require.NoError(t, err)
		require.NoError(t, device.AbortMultipartUpload(ctx, key, id))
	}
}
