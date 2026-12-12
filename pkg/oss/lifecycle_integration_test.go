//go:build integration

package oss_test

import (
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/linxin2429/Starling/pkg/oss"
)

// lifecycleBucket 独立于其他用例（TestMain 创建）：改写元数据与执行生命周期不影响并行的用例。
const lifecycleBucket = "iot-lifecycle"

// TestExportsLifecycle 验证 SeaweedFS 执行 iot-exports 的两条生命周期规则（规则同 deploy/seaweedfs/init-buckets.sh）。
// 本地全栈的 `weed server` 不含执行生命周期的 admin 与 worker，这里以 weed shell 的 s3.lifecycle.run-shard
// 手动执行一次（与 worker 的 s3_lifecycle 任务相同的执行引擎）。
func TestExportsLifecycle(t *testing.T) {
	ctx := context.Background()
	cfg := oss.DefaultConfig()
	cfg.Endpoint = swfs.Endpoint
	cfg.AccessKey, cfg.SecretKey = swfs.AdminAccessKey, swfs.AdminSecretKey
	c, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	b, err := c.Bucket(lifecycleBucket)
	require.NoError(t, err)
	putExportsLifecycle(ctx, t)

	tenant := uuid.New()
	key := func(dir, name string) oss.Key {
		k, err := oss.TenantKey(tenant, dir, name)
		require.NoError(t, err)
		return k
	}
	oldObject, newObject := key("old", "result.csv"), key("new", "result.csv")
	require.NoError(t, b.Put(ctx, oldObject, []byte("old"), "text/csv"))
	require.NoError(t, b.Put(ctx, newObject, []byte("new"), "text/csv"))
	oldUploadKey, newUploadKey := key("old", "upload.csv"), key("new", "upload.csv")
	oldUpload, err := b.CreateMultipartUpload(ctx, oldUploadKey, "text/csv")
	require.NoError(t, err)
	newUpload, err := b.CreateMultipartUpload(ctx, newUploadKey, "text/csv")
	require.NoError(t, err)

	// 对象 8 天前修改（超过 7 天）；分片上传 2 天前开始（超过 1 天）
	ageEntries(ctx, t, "/buckets/"+lifecycleBucket+"/"+tenant.String()+"/old", 8*24*time.Hour)
	ageEntries(ctx, t, "/buckets/"+lifecycleBucket+"/.uploads/"+oldUpload, 2*24*time.Hour)

	// -s3 为 S3 网关的 gRPC 端口（默认 S3 端口 + 10000）
	out, err := swfs.Shell(ctx, "s3.lifecycle.run-shard -s3 localhost:18333 -shards 0-15")
	require.NoError(t, err, out)

	_, err = b.Head(ctx, oldObject)
	require.ErrorIs(t, err, oss.ErrNotFound, "超过 7 天的对象被删除；run-shard 输出：%s", out)
	_, err = b.Head(ctx, newObject)
	require.NoError(t, err, "新对象保留")
	_, err = b.UploadPart(ctx, oldUploadKey, oldUpload, 1, []byte("x"))
	require.ErrorIs(t, err, oss.ErrNotFound, "超过 1 天的未完成分片上传被中止；run-shard 输出：%s", out)
	_, err = b.UploadPart(ctx, newUploadKey, newUpload, 1, []byte("x"))
	require.NoError(t, err, "新的分片上传保留")
}

// putExportsLifecycle 以 admin 身份写入与 init-buckets.sh 相同的两条规则，并确认读回。
func putExportsLifecycle(ctx context.Context, t *testing.T) {
	t.Helper()
	creds := aws.Credentials{AccessKeyID: swfs.AdminAccessKey, SecretAccessKey: swfs.AdminSecretKey}
	api := s3.New(s3.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(swfs.Endpoint), UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return creds, nil }),
	})
	all := &types.LifecycleRuleFilter{Prefix: aws.String("")}
	rules := []types.LifecycleRule{
		{
			ID: aws.String("expire-after-7-days"), Status: types.ExpirationStatusEnabled, Filter: all,
			Expiration: &types.LifecycleExpiration{Days: aws.Int32(7)},
		},
		{
			ID: aws.String("abort-incomplete-multipart-after-1-day"), Status: types.ExpirationStatusEnabled, Filter: all,
			AbortIncompleteMultipartUpload: &types.AbortIncompleteMultipartUpload{DaysAfterInitiation: aws.Int32(1)},
		},
	}
	_, err := api.PutBucketLifecycleConfiguration(ctx, &s3.PutBucketLifecycleConfigurationInput{
		Bucket:                 aws.String(lifecycleBucket),
		LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: rules},
	})
	require.NoError(t, err)
	got, err := api.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{
		Bucket: aws.String(lifecycleBucket),
	})
	require.NoError(t, err)
	require.Len(t, got.Rules, 2)
}

// ageEntries 把 filer 路径 path 下全部条目（含 path 本身）的修改与创建时间改到 age 之前：
// fs.meta.save 导出元数据，改写时间字段后 fs.meta.load 写回（写回产生的元数据事件由生命周期引擎重放）。
func ageEntries(ctx context.Context, t *testing.T, path string, age time.Duration) {
	t.Helper()
	const file = "/tmp/iot-age.meta" // 容器内路径
	out, err := swfs.Shell(ctx, "fs.meta.save -o "+file+" "+path)
	require.NoError(t, err, out)
	rc, err := swfs.Container.CopyFileFromContainer(ctx, file)
	require.NoError(t, err)
	raw, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.NotEmpty(t, raw, "%s 下没有元数据：%s", path, out)
	aged := rewriteMetaTimes(t, raw, uint64(time.Now().Add(-age).Unix()))
	require.NoError(t, swfs.Container.CopyToContainer(ctx, aged, file, 0o644))
	out, err = swfs.Shell(ctx, "fs.meta.load "+file)
	require.NoError(t, err, out)
}

// fs.meta.save 的格式：逐条为 4 字节大端长度 + filer_pb.FullEntry。按字段号改写（不依赖 SeaweedFS 的 Go 模块）：
// FullEntry.entry = 2 → Entry.attributes = 4 → FuseAttributes.mtime = 2、crtime = 6（Unix 秒）。
const (
	fullEntryEntry      protowire.Number = 2
	entryAttributes     protowire.Number = 4
	attributesMtime     protowire.Number = 2
	attributesCrtime    protowire.Number = 6
	metaLengthPrefixLen                  = 4
)

func rewriteMetaTimes(t *testing.T, raw []byte, unix uint64) []byte {
	t.Helper()
	var out []byte
	for len(raw) > 0 {
		require.GreaterOrEqual(t, len(raw), metaLengthPrefixLen)
		n := int(binary.BigEndian.Uint32(raw))
		require.GreaterOrEqual(t, len(raw), metaLengthPrefixLen+n)
		msg := raw[metaLengthPrefixLen : metaLengthPrefixLen+n]
		raw = raw[metaLengthPrefixLen+n:]
		msg = rewriteMessage(t, msg, fullEntryEntry, func(entry []byte) []byte {
			return rewriteMessage(t, entry, entryAttributes, func(attr []byte) []byte {
				return setVarints(t, attr, unix, attributesMtime, attributesCrtime)
			})
		})
		out = binary.BigEndian.AppendUint32(out, uint32(len(msg)))
		out = append(out, msg...)
	}
	return out
}

// rewriteMessage 以 fn 改写消息中字段号为 num 的子消息，其余字段原样保留。
func rewriteMessage(t *testing.T, msg []byte, num protowire.Number, fn func([]byte) []byte) []byte {
	t.Helper()
	var out []byte
	for len(msg) > 0 {
		n, typ, tagLen := protowire.ConsumeTag(msg)
		require.Positive(t, tagLen)
		valLen := protowire.ConsumeFieldValue(n, typ, msg[tagLen:])
		require.Positive(t, valLen)
		if n == num && typ == protowire.BytesType {
			v, _ := protowire.ConsumeBytes(msg[tagLen:])
			out = protowire.AppendTag(out, n, typ)
			out = protowire.AppendBytes(out, fn(v))
		} else {
			out = append(out, msg[:tagLen+valLen]...)
		}
		msg = msg[tagLen+valLen:]
	}
	return out
}

// setVarints 把消息中的 varint 字段 nums 设为 v（字段缺失时追加）。
func setVarints(t *testing.T, msg []byte, v uint64, nums ...protowire.Number) []byte {
	t.Helper()
	pending := map[protowire.Number]bool{}
	for _, n := range nums {
		pending[n] = true
	}
	var out []byte
	for len(msg) > 0 {
		n, typ, tagLen := protowire.ConsumeTag(msg)
		require.Positive(t, tagLen)
		valLen := protowire.ConsumeFieldValue(n, typ, msg[tagLen:])
		require.Positive(t, valLen)
		if pending[n] && typ == protowire.VarintType {
			delete(pending, n)
			out = protowire.AppendVarint(protowire.AppendTag(out, n, typ), v)
		} else {
			out = append(out, msg[:tagLen+valLen]...)
		}
		msg = msg[tagLen+valLen:]
	}
	for _, n := range nums {
		if pending[n] {
			out = protowire.AppendVarint(protowire.AppendTag(out, n, protowire.VarintType), v)
		}
	}
	return out
}
