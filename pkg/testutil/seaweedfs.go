//go:build integration

package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

// SeaweedFS 容器内端口与配置路径。
const (
	// SeaweedFSS3Port 是 S3 网关的容器内端口。
	SeaweedFSS3Port   = "8333/tcp"
	seaweedFSS3Config = "/etc/iot/s3.json"
)

// SeaweedFS 是测试用的 SeaweedFS 容器（master + volume + filer + S3 网关，与 deploy/seaweedfs/start.sh 的拓扑一致）。
// S3 身份有两个，凭据每次运行随机生成：
//
//   - Admin：全部权限（建桶、生命周期等运维操作）；
//   - App：与 start.sh 中业务服务的身份一致，只对启动时给出的 buckets 有读、写、列举、打标签权限
//     （按 bucket 授权；不能建桶，不会在上传时自动建桶，之后经 CreateBucket 创建的 bucket 不可访问）。
type SeaweedFS struct {
	// Container 是底层容器，可用于 Stop / Start 等故障注入。
	Container *testcontainers.DockerContainer
	// Endpoint 是宿主机上可访问的 S3 端点（http://host:port，随机端口）。
	Endpoint string
	// AdminAccessKey、AdminSecretKey 是 admin 身份的凭据。
	AdminAccessKey, AdminSecretKey string
	// AppAccessKey、AppSecretKey 是业务身份的凭据。
	AppAccessKey, AppSecretKey string
}

// StartSeaweedFS 启动 SeaweedFS 容器并创建 buckets，等待 S3 网关就绪后返回。调用方负责 Terminate。
func StartSeaweedFS(ctx context.Context, buckets ...string) (*SeaweedFS, error) {
	appActions := make([]string, 0, 4*len(buckets))
	for _, b := range buckets {
		for _, a := range []string{"Read", "Write", "List", "Tagging"} {
			appActions = append(appActions, a+":"+b)
		}
	}
	return StartSeaweedFSWithActions(ctx, appActions, buckets...)
}

// StartSeaweedFSWithActions 明确限制业务身份的动作和对象前缀，运维身份仅用于预建测试桶。
// 不追加默认权限，便于验证最小授权下的实际存取及禁止列桶等约束。
func StartSeaweedFSWithActions(ctx context.Context, appActions []string, buckets ...string) (*SeaweedFS, error) {
	s := &SeaweedFS{
		AdminAccessKey: "admin" + s3Credential(8), AdminSecretKey: s3Credential(20),
		AppAccessKey: "app" + s3Credential(8), AppSecretKey: s3Credential(20),
	}
	conf, err := s.s3Config(appActions)
	if err != nil {
		return nil, err
	}
	ctr, err := testcontainers.Run(ctx, SeaweedFSImage,
		testcontainers.WithExposedPorts(SeaweedFSS3Port),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			// 文件属主为 root，weed 以非 root 用户运行，因此需要其他用户可读（凭据只用于本次测试）
			Reader: strings.NewReader(conf), ContainerFilePath: seaweedFSS3Config, FileMode: 0o644,
		}),
		testcontainers.WithCmd("server", "-dir=/data", "-ip.bind=0.0.0.0",
			"-master.volumeSizeLimitMB=64", "-volume.max=0",
			"-filer", "-s3", "-s3.port=8333", "-s3.config="+seaweedFSS3Config, "-s3.autoCreateBucket=false"),
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			wait.ForHTTP("/healthz").WithPort(SeaweedFSS3Port).WithPollInterval(500*time.Millisecond)),
	)
	if err != nil {
		if ctr != nil {
			_ = ctr.Terminate(context.WithoutCancel(ctx))
		}
		return nil, fmt.Errorf("testutil: 启动 SeaweedFS 容器: %w", err)
	}
	s.Container = ctr
	ep, err := ctr.PortEndpoint(ctx, SeaweedFSS3Port, "http")
	if err != nil {
		_ = s.Terminate(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("testutil: 获取 SeaweedFS S3 端口: %w", err)
	}
	s.Endpoint = ep
	for _, b := range buckets {
		if err := s.CreateBucket(ctx, b); err != nil {
			_ = s.Terminate(context.WithoutCancel(ctx))
			return nil, err
		}
	}
	return s, nil
}

// s3Config 生成测试用 S3 身份配置。
func (s *SeaweedFS) s3Config(appActions []string) (string, error) {
	type cred struct {
		AccessKey string `json:"accessKey"`
		SecretKey string `json:"secretKey"`
	}
	type identity struct {
		Name        string   `json:"name"`
		Credentials []cred   `json:"credentials"`
		Actions     []string `json:"actions"`
	}
	b, err := json.Marshal(map[string][]identity{"identities": {
		{
			Name: "admin", Credentials: []cred{{s.AdminAccessKey, s.AdminSecretKey}},
			Actions: []string{"Admin", "Read", "Write", "List", "Tagging"},
		},
		{
			Name: "iot-app", Credentials: []cred{{s.AppAccessKey, s.AppSecretKey}},
			Actions: appActions,
		},
	}})
	if err != nil {
		return "", fmt.Errorf("testutil: 生成 SeaweedFS S3 配置: %w", err)
	}
	return string(b), nil
}

// CreateBucket 经 weed shell 创建 bucket（已存在时报错）。
func (s *SeaweedFS) CreateBucket(ctx context.Context, name string) error {
	out, err := s.Shell(ctx, "s3.bucket.create -name "+name)
	if err != nil {
		return err
	}
	if strings.Contains(strings.ToLower(out), "error") {
		return fmt.Errorf("testutil: 创建 bucket %s: %s", name, out)
	}
	return nil
}

// Shell 在容器内执行一条 weed shell 命令并返回输出（stdout 与 stderr 合并）。
func (s *SeaweedFS) Shell(ctx context.Context, command string) (string, error) {
	code, r, err := s.Container.Exec(ctx,
		[]string{"sh", "-c", "echo \"$0\" | weed shell -master=localhost:9333", command}, exec.Multiplexed())
	if err != nil {
		return "", fmt.Errorf("testutil: 执行 weed shell: %w", err)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return "", fmt.Errorf("testutil: 读取 weed shell 输出: %w", err)
	}
	if code != 0 {
		return string(b), fmt.Errorf("testutil: weed shell 退出码 %d: %s", code, b)
	}
	return string(b), nil
}

// Terminate 立即结束并删除容器。数据随容器丢弃，weed 收到停止信号后也会等满 10 秒宽限期。
func (s *SeaweedFS) Terminate(ctx context.Context) error {
	return s.Container.Terminate(ctx, testcontainers.StopTimeout(0))
}

// s3Credential 返回 n 字节随机数的十六进制形式（测试凭据）。
func s3Credential(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b) // Go 1.24 起永不返回错误
	return hex.EncodeToString(b)
}
